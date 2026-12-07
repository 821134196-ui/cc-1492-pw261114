"""模拟磁盘：独立的延迟域、故障注入域与崩溃域。

每块 :class:`SimDisk` 是一个**单服务器队列**：一次 fsync 请求从提交到
完成独占磁盘，后续请求（哪怕只有几十字节的短请求）也必须排队，因此
"慢盘拖住所有短请求" 的队头阻塞是自然涌现的，而不是特判。

持久化模型（与真实 Linux 语义对齐的保守版本）：

* ``VFile.append/rewrite`` 只修改内存脏页；
* ``fsync`` 成功时才把脏页写入真实文件并 ``os.fsync``，记录新的持久位点；
* ``fsync`` 失败时丢弃本次脏页，文件回退到上一个持久位点
  （真实块设备在 EIO 后不保证脏页落盘，队列只相信成功过的 fsync）；
* :meth:`SimDisk.crash` 模拟掉电：取消全部在途请求、丢弃所有脏页，
  真实文件保留最后一次成功 fsync 的内容，供重启恢复读取。
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from .clock import Clock, Future


class FsyncError(IOError):
    """fsync 被注入失败（磁盘仍存活，只是本次持久化没有生效）。"""


@dataclass
class FsyncContext:
    """传给故障钩子的单次 fsync 描述。"""

    disk: str
    kind: str          # "data" / "ack"
    path: str
    size: int          # 本次脏页字节数
    op_seq: int        # 该盘上的 fsync 序号（1 起）
    now: float


# 钩子签名
FailureHook = Callable[[FsyncContext], Optional[str]]
DelayHook = Callable[[FsyncContext], float]


@dataclass
class OpRecord:
    kind: str
    size: int
    enqueue_at: float
    start_at: float     # 实际占用磁盘（排队结束）的时刻
    finish_at: float
    ok: bool
    reason: Optional[str] = None

    @property
    def queue_wait_ms(self) -> float:
        return self.start_at - self.enqueue_at

    @property
    def service_ms(self) -> float:
        return self.finish_at - self.start_at


class VFile:
    """虚拟文件：durable 镜像真实文件，pending 是尚未 fsync 的脏页。"""

    def __init__(self, disk: "SimDisk", name: str):
        self.disk = disk
        self.name = name
        self.path = os.path.join(disk.root, name)
        self._fh = open(self.path, "a+b")
        self._fh.seek(0, os.SEEK_END)
        self.durable_size = self._fh.tell()
        self.pending = bytearray()
        self.replace_pending: Optional[bytes] = None  # 非 None 表示整体重写
        # fsync 失败后保留的待重放脏页：重新武装后下一次 fsync 自动补写
        self.replay_buffer = bytearray()
        self.replay_replace: Optional[bytes] = None

    def append(self, data: bytes) -> None:
        self.disk._check_alive()
        self.pending += data

    def rewrite(self, data: bytes) -> None:
        """整体替换文件内容（确认表双槽发布使用）。"""
        self.disk._check_alive()
        self.replace_pending = bytes(data)
        self.pending = bytearray(data)

    def dirty_bytes(self) -> int:
        return len(self.pending)

    def _commit(self) -> None:
        if self.replace_pending is not None:
            self._fh.seek(0)
            self._fh.truncate()
            self._fh.write(self.replace_pending)
            self.replace_pending = None
        elif self.pending:
            self._fh.seek(0, os.SEEK_END)
            self._fh.write(bytes(self.pending))
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self.pending = bytearray()
        self.replace_pending = None
        self._fh.seek(0, os.SEEK_END)
        self.durable_size = self._fh.tell()

    def _discard_pending(self) -> None:
        # 失败不丢数据：脏页转入重放缓冲，重新武装后下一次 fsync 补写
        if self.replace_pending is not None:
            self.replay_replace = self.replace_pending
            self.replay_buffer = bytearray(self.replace_pending)
        elif self.pending:
            self.replay_buffer += self.pending
        self.pending = bytearray()
        self.replace_pending = None

    def rearm_replay(self) -> None:
        """fsync 失败后的重试：把重放缓冲重新装回脏页。"""
        if self.replay_replace is not None:
            self.replace_pending = self.replay_replace
            self.pending = bytearray(self.replay_replace)
            self.replay_replace = None
        elif self.replay_buffer:
            self.pending = bytearray(self.replay_buffer)
        self.replay_buffer = bytearray()

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass


class SimDisk:
    """带服务时间、排队、故障注入和掉电模拟的单盘。"""

    def __init__(
        self,
        name: str,
        root: str,
        clock: Clock,
        base_write_ms: float = 0.2,
        base_fsync_ms: float = 1.0,
        write_per_kb: float = 0.01,
        fsync_per_kb: float = 0.02,
    ):
        self.name = name
        self.root = root
        self.clock = clock
        os.makedirs(root, exist_ok=True)
        self.base_write_ms = base_write_ms
        self.base_fsync_ms = base_fsync_ms
        self.write_per_kb = write_per_kb
        self.fsync_per_kb = fsync_per_kb

        self._files: Dict[str, VFile] = {}
        self._pending_timers: List[Future] = []
        self.busy_until: float = 0.0
        self.crashed: bool = False
        self._op_seq = 0

        # 慢盘窗口：[(start_ms, end_ms, factor), ...]
        self.slow_windows: List[tuple] = []
        # 故障钩子（由 replay / 测试安装）
        self.failure_hook: Optional[FailureHook] = None
        self.delay_hook: Optional[DelayHook] = None

        self.stats: List[OpRecord] = []

    # ---- 文件句柄 ----
    def get_file(self, name: str) -> VFile:
        self._check_alive()
        vf = self._files.get(name)
        if vf is None:
            vf = VFile(self, name)
            self._files[name] = vf
        return vf

    def path_of(self, name: str) -> str:
        return os.path.join(self.root, name)

    # ---- 慢盘注入 ----
    def add_slow_window(self, start_ms: float, end_ms: float, factor: float) -> None:
        self.slow_windows.append((start_ms, end_ms, factor))

    def stall(self, until_ms: float) -> None:
        """让磁盘忙到 until_ms（模拟一次卡顿 / 长服务）。"""
        self.busy_until = max(self.busy_until, until_ms)

    def schedule_stall(self, at_ms: float, until_ms: float) -> None:
        """在虚拟时刻 at_ms 注入一次持续到 until_ms 的卡顿。

        卡顿实现为一次占用单服务器队列的长 fsync（内部 flush 标记）：
        它真实地把 busy_until 推到 until_ms，并在 stats 里留一条
        kind="stall" 记录，因此窗口内提交的所有 fsync 都排队到它之后。
        """
        at = max(self.clock.now, at_ms)

        def _fire():
            if self.crashed:
                return
            start = max(self.clock.now, self.busy_until)
            finish = max(until_ms, start)
            self.busy_until = finish
            fut: Future = Future(self.clock)
            self._pending_timers.append(fut)

            def _done():
                if not self.crashed:
                    self.stats.append(OpRecord(
                        kind="stall", size=0, enqueue_at=at,
                        start_at=start, finish_at=finish, ok=True))
                    fut.set_result(None)

            self.clock.schedule(finish - self.clock.now, _done)

        self.clock.schedule(at - self.clock.now, _fire)

    def _slow_factor(self, now: float) -> float:
        factor = 1.0
        for start, end, f in self.slow_windows:
            if start <= now < end:
                factor = max(factor, f)
        return factor

    # ---- 核心：fsync 入队 ----
    def fsync(self, vf: VFile, kind: str) -> Future:
        self._check_alive()
        if vf.dirty_bytes() == 0:
            f: Future = Future(self.clock)
            f.set_result(None)
            return f

        self._op_seq += 1
        size = vf.dirty_bytes()
        # 服务开始时刻 = 排队到单服务器空闲的时刻；慢窗口按开始时刻评估
        start = max(self.clock.now, self.busy_until)
        ctx = FsyncContext(
            disk=self.name,
            kind=kind,
            path=vf.path,
            size=size,
            op_seq=self._op_seq,
            now=start,
        )
        svc = (
            self.base_write_ms + self.write_per_kb * size / 1024.0
            + self.base_fsync_ms + self.fsync_per_kb * size / 1024.0
        ) * self._slow_factor(start)
        if self.delay_hook is not None:
            svc += self.delay_hook(ctx)

        finish = start + svc
        self.busy_until = finish
        fut: Future = Future(self.clock)
        enqueue_at = self.clock.now

        def _done() -> None:
            if self.crashed:
                # 崩溃路径统一在 crash() 处理，这里兜底
                fut.cancel()
                return
            # 按名重新解析句柄：崩溃重开后旧 VFile 的文件句柄已失效
            live = self._files.get(vf.name)
            if live is None or live is not vf:
                fut.cancel()
                return
            reason = self.failure_hook(ctx) if self.failure_hook is not None else None
            rec = OpRecord(
                kind=kind, size=size, enqueue_at=enqueue_at,
                start_at=start, finish_at=self.clock.now,
                ok=reason is None, reason=reason,
            )
            self.stats.append(rec)
            if reason is not None:
                live._discard_pending()
                fut.set_exception(FsyncError(f"{self.name}:{kind} fsync failed ({reason})"))
            else:
                live._commit()
                fut.set_result(None)

        self.clock.schedule(finish - self.clock.now, _done)
        self._pending_timers.append(fut)
        fut.add_done_callback(lambda _f: self._pending_timers.remove(_f)
                              if _f in self._pending_timers else None)
        return fut

    # ---- 掉电 / 恢复 ----
    def crash(self) -> None:
        """模拟掉电：在途请求全部取消，脏页全部丢弃，真实文件不动。"""
        self.crashed = True
        self.busy_until = self.clock.now
        timers = self._pending_timers
        self._pending_timers = []
        for f in timers:
            # 静默取消：掉电不触发业务回调（业务 Future 在队列层统一取消）
            f._callbacks.clear()
            f.cancel()
        for vf in list(self._files.values()):
            vf.pending = bytearray()
            vf.replace_pending = None
            vf.replay_buffer = bytearray()
            vf.replay_replace = None
            vf.close()
        self._files.clear()

    def reopen(self) -> None:
        if not self.crashed:
            raise RuntimeError("disk not crashed")
        self.crashed = False
        self.busy_until = self.clock.now
        self._files.clear()
        self._pending_timers = []
        # 句柄按需重新打开，durable_size 从真实文件读出

    def _check_alive(self) -> None:
        if self.crashed:
            raise IOError(f"disk {self.name} is crashed")

    # ---- 统计 ----
    def n_ops(self, kind: Optional[str] = None) -> int:
        return sum(1 for r in self.stats if kind is None or r.kind == kind)

    def n_failed(self, kind: Optional[str] = None) -> int:
        return sum(1 for r in self.stats if not r.ok and (kind is None or r.kind == kind))

    def queue_wait_ms(self) -> List[float]:
        """每条请求在队列里等待前一条完成的时间。"""
        return [r.queue_wait_ms for r in self.stats]
