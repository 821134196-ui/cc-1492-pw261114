"""持久队列与屏障（Barrier）。

一个 Barrier 是一批写入/确认的依赖节点，携带两条落盘边：

    data flush (fast disk)  ──►  send futures 成功
                         └──►  ack flush (slow disk) ──► ack futures 成功

不变量（由调度器和本类共同保证）：

1. send 报告成功 ⇒ 对应帧已在数据盘成功 fsync，掉电不丢；
2. ack flush 提交前，其覆盖的全部 seq 的数据帧已先 fsync（依赖边）；
3. ack 按屏障 id 次序完成确认表发布，乱序完成的屏障只能等待，
   因此确认表水位永远代表一个合法前缀；
4. 重启后 watermark 之下不重投递，watermark 之上的已持久化记录全部重投递，
   已报告 send 成功但未确认的记录不会消失。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from .acktable import AckTable
from .clock import Clock, Future
from .datalog import DataLog, Record
from .simdisk import SimDisk


@dataclass
class Barrier:
    bid: int
    send_seqs: List[int] = field(default_factory=list)
    ack_seqs: List[int] = field(default_factory=list)
    closed: bool = False
    # 依赖边对应的 Future（由调度器填充）
    data_fut: Optional[Future] = None
    ack_fut: Optional[Future] = None
    ack_published: bool = False       # 确认表是否已按序发布本屏障
    # 客户端完成占位
    send_futures: Dict[int, Future] = field(default_factory=dict)
    ack_futures: Dict[int, Future] = field(default_factory=dict)
    enqueued_at: float = 0.0
    closed_at: float = 0.0
    data_done_at: float = 0.0
    ack_done_at: float = 0.0
    payloads: Dict[int, bytes] = field(default_factory=dict)

    def all_send_seqs(self) -> List[int]:
        return list(self.send_seqs)


class PersistentQueue:
    def __init__(self, clock: Clock, data_disk: SimDisk, ack_disk: SimDisk,
                 segment_bytes: int = 1 << 20):
        self.clock = clock
        self.data_disk = data_disk
        self.ack_disk = ack_disk
        self.datalog = DataLog(data_disk, segment_bytes=segment_bytes)
        self.acktable = AckTable(ack_disk)

        self._next_seq = 1
        self._next_bid = 1
        self.open_barrier: Optional[Barrier] = None
        self.flight: Dict[int, Barrier] = {}

        # 重启恢复视图
        self.watermark: int = self.acktable.watermark
        self._recover_next_seq()

        # 指标
        self.send_events: List[tuple] = []   # (seq, submit_at, done_at, ok)
        self.ack_events: List[tuple] = []

    # ---- 恢复 ----
    def _recover_next_seq(self) -> None:
        recs = self.datalog.read_all()
        max_seq = max((r.seq for r in recs), default=0)
        self._next_seq = max_seq + 1
        self._recovered_records = recs

    def recovered_pending(self) -> List[Record]:
        """重启后需要重投递的记录：已持久化但未确认。"""
        return [r for r in self._recovered_records
                if not self.acktable.is_acked(r.seq)]

    # ---- 屏障生命周期 ----
    def begin_barrier(self) -> Barrier:
        if self.open_barrier is not None:
            raise RuntimeError("a barrier is already open")
        b = Barrier(bid=self._next_bid, enqueued_at=self.clock.now)
        self._next_bid += 1
        self.open_barrier = b
        self.flight[b.bid] = b
        return b

    def close_barrier(self) -> Barrier:
        b = self.open_barrier
        assert b is not None
        b.closed = True
        b.closed_at = self.clock.now
        self.open_barrier = None
        return b

    # ---- 生产 ----
    def send(self, payload: bytes, barrier: Optional[Barrier] = None) -> tuple:
        """提交一条消息，返回 (seq, Future)。Future 成功即已持久化。"""
        b = barrier or self.open_barrier
        if b is None:
            b = self.begin_barrier()
            auto_close = True
        else:
            auto_close = False
        seq = self._next_seq
        self._next_seq += 1
        self.datalog.append(seq, payload)
        b.send_seqs.append(seq)
        b.payloads[seq] = payload
        fut: Future = Future(self.clock)
        b.send_futures[seq] = fut
        self.send_events.append((seq, self.clock.now, None, False))
        if auto_close:
            self.close_barrier()
        return seq, fut

    # ---- 确认 ----
    def acknowledge(self, seq: int, barrier: Optional[Barrier] = None) -> Future:
        b = barrier or self.open_barrier
        if b is None:
            b = self.begin_barrier()
            auto_close = True
        else:
            auto_close = False
        b.ack_seqs.append(seq)
        fut: Future = Future(self.clock)
        b.ack_futures[seq] = fut
        self.ack_events.append((seq, self.clock.now, None, False))
        if auto_close:
            self.close_barrier()
        return fut

    # ---- 调度器回调入口 ----
    def resolve_sends(self, barrier: Barrier, ok: bool,
                      exc: Optional[BaseException] = None) -> None:
        barrier.data_done_at = self.clock.now
        for seq, fut in barrier.send_futures.items():
            if fut.done():
                continue
            if ok:
                fut.set_result(seq)
                self._mark_send(seq, True)
            else:
                fut.set_exception(exc or IOError("data flush failed"))
                self._mark_send(seq, False)

    def publish_ack(self, barrier: Barrier) -> bool:
        """把屏障的确认合入确认表（内存态），返回是否有变化。"""
        if not barrier.ack_seqs:
            return False
        return self.acktable.acknowledge(barrier.ack_seqs)

    def resolve_acks(self, barrier: Barrier, ok: bool,
                     exc: Optional[BaseException] = None) -> None:
        barrier.ack_done_at = self.clock.now
        barrier.ack_published = ok
        if ok:
            self.watermark = self.acktable.watermark
        for seq, fut in barrier.ack_futures.items():
            if fut.done():
                continue
            if ok:
                fut.set_result(seq)
            else:
                fut.set_exception(exc or IOError("ack flush failed"))
        # 记录完成时刻
        for i, (s, submit, _d, _ok) in enumerate(self.ack_events):
            if s in barrier.ack_futures and _d is None:
                self.ack_events[i] = (s, submit, self.clock.now, ok)

    def _mark_send(self, seq: int, ok: bool) -> None:
        for i, (s, submit, _d, _ok) in enumerate(self.send_events):
            if s == seq and _d is None:
                self.send_events[i] = (s, submit, self.clock.now, ok)

    # ---- 崩溃 / 重启 ----
    def crash(self) -> None:
        """掉电：取消所有在途客户端 Future（调用方负责重放重试）。"""
        for b in self.flight.values():
            for fut in list(b.send_futures.values()):
                fut.cancel()
            for fut in list(b.ack_futures.values()):
                fut.cancel()
            if b.data_fut is not None:
                b.data_fut.cancel()
            if b.ack_fut is not None:
                b.ack_fut.cancel()
        self.data_disk.crash()
        self.ack_disk.crash()

    def restart(self) -> "PersistentQueue":
        """从两块盘的真实文件重建队列。"""
        self.data_disk.reopen()
        self.ack_disk.reopen()
        return PersistentQueue(
            self.clock, self.data_disk, self.ack_disk,
            segment_bytes=self.datalog.segment_bytes,
        )

    # ---- 视图 ----
    def durable_records(self) -> List[Record]:
        return self.datalog.read_all()

    def in_flight_seqs(self) -> Set[int]:
        out: Set[int] = set()
        for b in self.flight.values():
            out.update(b.send_seqs)
        return out
