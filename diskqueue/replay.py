"""样本重放、故障注入与正确性不变量校验。

执行模型
========

:class:`ReplayRunner` 把一份 :class:`Workload` 脚本交给指定调度器执行：

* send 按计划时刻进入调度器，返回 Future；Future 成功 = 数据已 fsync，
  成功回调里立刻从**真实数据文件**回读校验帧确实持久
  （"报告成功的写入不消失"）；
* send 成功后 ack_delay_ms 注入对应 ack；
* fsync 失败（非崩溃）由调度器重试，最终成功；
* 崩溃点触发后两块盘同时掉电，在途 Future 全部取消；随后从真实文件
  重建队列与调度器，把未拿到成功的 send 用原 payload 重投，
  并对恢复出的未确认记录补确认 —— 即真实生产者的 at-least-once 重放。

注入锚点
========

anchor ∈ {"data-fsync","ack-fsync","send-ok","barrier-close"}，
CrashSpec 在第 nth 次匹配锚点的事件完成后立即崩溃。
"""
from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .clock import Clock, Future
from .queue import PersistentQueue
from .scheduler import SchedConfig, make_scheduler
from .simdisk import FsyncContext, SimDisk
from .workload import Workload


@dataclass
class CrashSpec:
    anchor: str
    nth: int = 1
    fired: bool = False


@dataclass
class FsyncFail:
    disk: str              # "data" / "ack"
    nth: int
    reason: str = "injected-eio"


@dataclass
class ReplayResult:
    policy: str
    crashes: int = 0
    fsync_failures: int = 0
    confirmed: Dict[int, bytes] = field(default_factory=dict)
    final_pending: Dict[int, bytes] = field(default_factory=dict)
    final_watermark: int = 0
    violations: List[str] = field(default_factory=list)
    finish_ms: float = 0.0
    send_latency: List[float] = field(default_factory=list)
    ack_latency: List[float] = field(default_factory=list)
    barrier_sizes: List[int] = field(default_factory=list)
    data_ops: int = 0
    ack_ops: int = 0
    redelivered: int = 0
    retried_sends: int = 0
    last_arrival_ms: float = 0.0


class ReplayRunner:
    def __init__(self, base_dir: str, policy: str,
                 cfg: Optional[SchedConfig] = None,
                 data_params: Optional[dict] = None,
                 ack_params: Optional[dict] = None):
        self.base_dir = base_dir
        self.policy = policy
        self.cfg = cfg or SchedConfig()
        self.data_params = data_params or {}
        self.ack_params = ack_params or {}
        self.crash_specs: List[CrashSpec] = []
        self.fsync_fails: List[FsyncFail] = []
        # 慢盘注入：(disk, start_ms, end_ms, factor)
        self.slow_windows: List[tuple] = []
        # 卡顿注入：(disk, start_ms, until_ms)
        self.stalls: List[tuple] = []
        self.ack_delay_ms = 40.0

    def add_slow_window(self, disk: str, start_ms: float,
                        end_ms: float, factor: float) -> "ReplayRunner":
        self.slow_windows.append((disk, start_ms, end_ms, factor))
        return self

    def add_stall(self, disk: str, start_ms: float,
                  until_ms: float) -> "ReplayRunner":
        self.stalls.append((disk, start_ms, until_ms))
        return self

    def add_crash(self, anchor: str, nth: int = 1) -> "ReplayRunner":
        self.crash_specs.append(CrashSpec(anchor=anchor, nth=nth))
        return self

    def add_fsync_fail(self, disk: str, nth: int,
                       reason: str = "injected-eio") -> "ReplayRunner":
        self.fsync_fails.append(FsyncFail(disk, nth, reason))
        return self

    # ================= 构建 =================
    def _fresh_path(self) -> str:
        run_dir = os.path.join(self.base_dir, f"run-{self.policy}")
        if os.path.exists(run_dir):
            shutil.rmtree(run_dir)
        os.makedirs(run_dir, exist_ok=True)
        return run_dir

    def _build_disks(self, run_dir: str):
        clock = Clock()
        data_disk = SimDisk("data", os.path.join(run_dir, "data"), clock,
                            **self.data_params)
        ack_disk = SimDisk("ack", os.path.join(run_dir, "ack"), clock,
                           **self.ack_params)
        self._install_failure_hooks(data_disk, ack_disk)
        for disk, s, e, factor in self.slow_windows:
            target = data_disk if disk == "data" else ack_disk
            target.add_slow_window(s, e, factor)
        for disk, s, until in self.stalls:
            target = data_disk if disk == "data" else ack_disk
            target.schedule_stall(s, until)
        return clock, data_disk, ack_disk

    def _install_failure_hooks(self, data_disk: SimDisk,
                               ack_disk: SimDisk) -> None:
        fails: Dict[str, set] = {"data": set(), "ack": set()}
        for f in self.fsync_fails:
            fails[f.disk].add(f.nth)
        counts = {"data": 0, "ack": 0}

        def hook(ctx: FsyncContext):
            key = "data" if ctx.kind == "data" else "ack"
            counts[key] += 1
            return "injected-eio" if counts[key] in fails[key] else None

        data_disk.failure_hook = hook
        ack_disk.failure_hook = hook

    # ================= 主运行 =================
    def run(self, wl: Workload) -> ReplayResult:
        run_dir = self._fresh_path()
        clock, data_disk, ack_disk = self._build_disks(run_dir)
        q = PersistentQueue(clock, data_disk, ack_disk)
        sched = make_scheduler(self.policy, q, self.cfg)

        self.result = ReplayResult(
            policy=self.policy, fsync_failures=len(self.fsync_fails))
        self.clock = clock
        self.q = q
        self.sched = sched
        self.anchor_counts: Dict[str, int] = {}
        self.pending_crash = list(self.crash_specs)
        self.crash_requested = False
        self._install_crash_hooks()

        # 已提交未成功的 send（唯一 id -> payload），崩溃后据此重试
        self.inflight: Dict[int, bytes] = {}
        self._inflight_id = 0
        self.confirmed: Dict[int, bytes] = {}
        self.ops = wl.finalize()
        # runner 配置的 ack 延迟优先；工作负载自带的值仅在 runner 未显式设置时兜底
        self.ack_delay = self.ack_delay_ms

        # 注册全部 send 到达事件
        for op in self.ops:
            if op.kind == "send":
                clock.schedule(max(0.0, op.time_ms - clock.now),
                               lambda o=op: self.submit_send(o.payload,
                                                             submit_at=o.time_ms))

        self._event_loop()
        self._audit()
        r = self.result
        r.finish_ms = clock.now
        r.last_arrival_ms = max((o.time_ms for o in self.ops), default=0.0)
        r.data_ops = data_disk.n_ops("data")
        r.ack_ops = ack_disk.n_ops("ack")
        r.confirmed = dict(self.confirmed)
        if hasattr(sched, "barrier_sizes"):
            r.barrier_sizes = list(sched.barrier_sizes)
        return r

    # ---- 事件循环：逐事件推进，崩溃在事件边界处理 ----
    def _event_loop(self) -> None:
        guard = 0
        while self.clock.pending() > 0:
            nxt = self.clock.next_event_at()
            assert nxt is not None
            self.clock.advance(nxt - self.clock.now)
            self._due_acks()
            guard += 1
            if guard > 200000:
                raise RuntimeError("runaway event loop")
            if self.crash_requested:
                self._handle_crash()
                self.crash_requested = False
        # 关闭可能残留的开放屏障并排空
        self.sched.drain()
        if self.crash_requested:
            self._handle_crash()
            self.sched.drain()

    # ---- send / ack 提交 ----
    def submit_send(self, payload: bytes, submit_at: Optional[float] = None,
                    retry: bool = False) -> None:
        if submit_at is None:
            submit_at = self.clock.now
        inflight_id = self._inflight_id
        self._inflight_id += 1
        self.inflight[inflight_id] = payload
        if retry:
            self.result.retried_sends += 1
        seq, fut = self.sched.send(payload)

        def _done(f: Future) -> None:
            if f.cancelled:
                return
            if f.ok():
                self._verify_durable(seq, payload)
                self.confirmed[seq] = payload
                self.inflight.pop(inflight_id, None)
                self.result.send_latency.append(self.clock.now - submit_at)
                self.clock.schedule(
                    self.ack_delay, lambda s=seq: self.submit_ack(s))
                self._anchor("send-ok")
            else:
                self.result.violations.append(
                    f"send seq={seq} 最终失败: {f.error()}")

        fut.add_done_callback(_done)

    def submit_ack(self, seq: int) -> None:
        t0 = self.clock.now
        fut = self.sched.acknowledge(seq)

        def _done(f: Future) -> None:
            if f.cancelled or not f.ok():
                return
            self.result.ack_latency.append(self.clock.now - t0)

        fut.add_done_callback(_done)

    def _due_acks(self) -> None:
        # ack 通过 clock.schedule 注册，无需额外处理；保留钩子
        pass

    # ---- 崩溃锚点 ----
    def _install_crash_hooks(self) -> None:
        sched = self.sched
        runner = self

        sched.hook_data_fsynced = lambda b: runner._anchor("data-fsync")           # type: ignore[assignment]
        sched.hook_barrier_published = lambda b: runner._anchor("barrier-close")   # type: ignore[assignment]
        sched.hook_ack_fsynced = lambda b: runner._anchor("ack-fsync")             # type: ignore[assignment]

    def _anchor(self, name: str) -> None:
        self.anchor_counts[name] = self.anchor_counts.get(name, 0) + 1
        n = self.anchor_counts[name]
        for spec in self.pending_crash:
            if not spec.fired and spec.anchor == name and spec.nth == n:
                spec.fired = True
                self.crash_requested = True

    # ---- 崩溃恢复 + 重放 ----
    def _handle_crash(self) -> None:
        self.sched.on_crash()
        self.q.crash()
        self.result.crashes += 1
        # 从真实文件重建，并把 runner 的活动引用整体切换过去
        q2 = self.q.restart()
        sched2 = make_scheduler(self.policy, q2, self.cfg)
        self.q, self.sched = q2, sched2
        self._install_crash_hooks()
        # 1) 恢复出的持久记录：未确认的算重投递
        recovered = q2.recovered_pending()
        self.result.redelivered += len(recovered)
        for r in recovered:
            self.confirmed.setdefault(r.seq, r.payload)

        # 2) 崩溃前没成功的 send：用原 payload 重投
        retry_payloads = list(self.inflight.values())
        self.inflight.clear()
        for payload in retry_payloads:
            self.submit_send(payload, submit_at=self.clock.now, retry=True)
        sched2.drain()

        # 3) 对恢复出的未确认记录补 ack（模拟消费者重投递后再次确认）
        for r in recovered:
            self.submit_ack(r.seq)
        sched2.drain()

    # ---- 校验 ----
    def _verify_durable(self, seq: int, payload: bytes) -> None:
        recs = {r.seq: r.payload for r in self.q.datalog.read_all()}
        if seq not in recs or recs[seq] != payload:
            self.result.violations.append(
                f"send-ok 回调时 seq={seq} 未在真实数据文件中找到一致帧")

    def _audit(self) -> None:
        q = self.q
        on_disk = {r.seq: r.payload for r in q.datalog.read_all()}
        # 不变量 1：报告成功的写入不消失、不损坏
        for seq, payload in self.confirmed.items():
            if seq not in on_disk:
                self.result.violations.append(
                    f"丢失！已报告成功的 seq={seq} 不在数据盘文件中")
            elif on_disk[seq] != payload:
                self.result.violations.append(
                    f"损坏！seq={seq} 持久化 payload 与提交不一致")
        # 不变量 2：确认表引用的每个 seq 都有数据帧（D→A 依赖）
        st = q.acktable.durable_state()
        acked = list(range(1, st.watermark + 1)) + list(st.acked_seqs)
        for seq in acked:
            if seq not in on_disk:
                self.result.violations.append(
                    f"确认表引用了数据盘不存在的 seq={seq}")
        # 不变量 3：水位合法
        max_seq = max(on_disk, default=0)
        if st.watermark > max_seq:
            self.result.violations.append(
                f"确认水位 {st.watermark} 超过最大持久化 seq {max_seq}")
        self.result.final_watermark = st.watermark
        self.result.final_pending = {
            s: p for s, p in on_disk.items()
            if s > st.watermark and s not in st.acked_seqs
        }
