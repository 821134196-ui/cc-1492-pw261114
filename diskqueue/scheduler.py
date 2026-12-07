"""依赖感知的批量落盘调度器。

依赖模型（每个屏障内部）
========================

    send 到达 ──► data fsync(fast) ──► send Future 成功（对客户端可见）
                          │
                          └──(边 D→A)──► ack fsync(slow) ──► ack Future 成功

* 数据先于确认：ack fsync 提交时，它覆盖的所有 seq 必然已经在数据盘
  持久化，满足"一次确认落盘前应保证覆盖的数据都可恢复"；
* 磁盘是单服务器队列，同一盘上的 fsync 天然按提交顺序完成；
* 确认表发布必须按屏障 id 次序（见 :meth:`_try_publish_acks`），
  数据 flush 可以乱序完成，确认边只允许按序进入确认盘。

两种策略
========

UnifiedBarrierScheduler（统一大批量）
    同时只有一个在飞屏障，攒满 max_batch 或 linger_ms 后关闭；
    数据与确认绑定推进，确认盘慢时整个流水线停住 —— 所有后续短请求
    （哪怕只写数据盘）都被挡在屏障外等待，即慢盘队头阻塞。

AdaptiveBarrierScheduler（自适应屏障）
    小屏障流水线：屏障达到 target_batch / linger 即关闭并立刻开新屏障，
    数据盘持续接收新屏障；多个数据 fsync 在数据盘排队，确认边按序、
    流水线化地喂给确认盘，单个慢确认 fsync 不再阻塞新数据的持久化。
    target_batch 按确认盘 EWMA 服务时间自适应：确认盘越慢，屏障越大，
    用更少的 ack fsync 摊薄固定开销；越快则屏障越小，降低短请求等待。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional

from .clock import Clock, Future
from .queue import Barrier, PersistentQueue


@dataclass
class SchedConfig:
    max_batch: int = 200          # 统一策略：单屏障最大消息数
    linger_ms: float = 2.0        # 统一策略：最长驻留
    target_batch: int = 32        # 自适应：初始目标屏障大小
    min_batch: int = 4
    max_adaptive_batch: int = 256
    ack_ewma_alpha: float = 0.3   # 确认盘服务时间 EWMA 平滑系数
    ack_target_ms: float = 6.0    # 期望单次 ack fsync 的服务时间预算
    ack_high_watermark: int = 6   # 自适应：在飞确认屏障数上限（反压）


class BaseScheduler:
    """公共骨架：屏障内 data→ack 依赖、按序确认发布、失败重试。"""

    policy_name = "base"

    def __init__(self, q: PersistentQueue, cfg: SchedConfig):
        self.q = q
        self.clock: Clock = q.clock
        self.cfg = cfg
        self._linger_timer: Optional[Future] = None
        # 确认发布队列：屏障按 bid 排队，只有队首允许提交 ack fsync
        self._ack_head: int = 1
        self._ack_in_flight = False   # 确认盘串行化：同一时刻只允许一个 ack fsync
        self._last_ack_fut: Optional[Future] = None
        # 重试记账
        self.data_retries = 0
        self.ack_retries = 0
        self.max_retries = 8

    # ---- 供工作负载调用 ----
    def send(self, payload: bytes) -> tuple:
        raise NotImplementedError

    def acknowledge(self, seq: int) -> Future:
        raise NotImplementedError

    def tick(self) -> None:
        """驱动定时器到期等内联事件（虚拟时钟 pump 也会触发）。"""

    def drain(self) -> None:
        """推进到所有在飞工作完成（无故障场景）。"""
        while self.clock.pump():
            pass

    # ---- 屏障落盘编排 ----
    def _start_data_flush(self, b: Barrier) -> None:
        b.data_fut = self.q.datalog.flush()
        if b.data_fut is None:
            # 无数据脏页：纯确认屏障，直接满足 D→A 依赖并进入确认边
            b.data_done_at = self.clock.now
            sentinel: Future = Future(self.clock)
            sentinel.set_result(None)
            b.data_fut = sentinel
            self.hook_data_fsynced(b)
            self._on_data_done(b, ok=True, exc=None)
            return
        b.data_fut.add_done_callback(lambda f, bb=b: self._on_data_done(
            bb, ok=f.ok(), exc=f.error()))
        if b.data_fut is not None:
            b.data_fut.add_done_callback(
                lambda f, bb=b: self.hook_data_fsynced(bb)
                if not f.cancelled and f.ok() else None)

    def _on_data_done(self, b: Barrier, ok: bool,
                      exc: Optional[BaseException]) -> None:
        if not ok:
            # 数据 fsync 失败：VFile 已把脏页转入重放缓冲，直接重发
            self.data_retries += 1
            if self.data_retries > self.max_retries:
                self.q.resolve_sends(b, ok=False, exc=exc)
                return
            self._start_data_flush(b)
            return
        # 边 1：数据已持久化，send 可以对客户端报告成功
        self.q.resolve_sends(b, ok=True)
        # 边 2：进入按序确认发布流程
        self._try_publish_acks()

    def _try_publish_acks(self) -> None:
        """按 bid 次序发布确认：队首屏障数据完成后才允许提交 ack fsync。

        只推进游标、不在循环里移除屏障 —— 屏障的移除统一在
        :meth:`_after_ack` 完成，避免后续 data 完成回调再进入本函数时
        游标已越过未发布的屏障而将其永久跳过。
        """
        if not self.q.flight:
            return
        # 游标始终对齐到最小在飞 bid：已收尾屏障会从 flight 移除，
        # 游标若越过新队首必须回退，否则会永久卡住后续发布
        head = min(self.q.flight)
        if self._ack_head != head:
            self._ack_head = head
        while self._ack_head in self.q.flight:
            b = self.q.flight[self._ack_head]
            if b.ack_published:
                self._ack_head += 1
                continue
            if b.ack_fut is not None or self._ack_in_flight:
                return  # 确认盘串行：上一个 ack fsync 未完成，后续必须等
            if b.data_fut is None or not b.data_fut.done() or not b.data_fut.ok():
                return  # 队头数据没好，后面一律等（确认次序约束）
            # 队首数据已持久化 —— 满足 D→A 依赖
            if not b.ack_seqs:
                # 纯数据屏障：没有确认边，直接收尾并统一移除
                self._after_ack(b, True, None)
                self._ack_head += 1
                continue
            self._publish_one(b)
            self._ack_head += 1

    def _publish_one(self, b: Barrier) -> None:
        changed = self.q.publish_ack(b)
        self.hook_barrier_published(b)
        if not changed:
            # 本屏障没有引入任何新确认：确认表状态与最近一次成功发布一致，
            # 直接收尾。绝不能复用在途的上一个 ack Future —— 它完成只代表
            # 旧代数落盘，会让本代静默丢失（内存水位与磁盘水位分叉）。
            self._after_ack(b, True, None)
            return
        fut = self.q.acktable.flush()
        assert fut is not None
        b.ack_fut = fut
        self._last_ack_fut = fut
        self._ack_in_flight = True
        fut.add_done_callback(lambda f, bb=b: self._on_ack_done(bb, f))
        fut.add_done_callback(
            lambda f, bb=b: self.hook_ack_fsynced(bb)
            if not f.cancelled and f.ok() else None)

    def _on_ack_done(self, b: Barrier, f: Future) -> None:
        self._ack_in_flight = False
        if not f.ok():
            # 确认 fsync 失败：状态仍是脏的，按序重发
            self.ack_retries += 1
            if self.ack_retries > self.max_retries:
                self._after_ack(b, False, f.error())
                return
            self._ack_in_flight = True
            retry = self.q.acktable.flush()
            if retry is None:
                self._ack_in_flight = False
                self._after_ack(b, True, None)
                self._try_publish_acks()
                return
            b.ack_fut = retry
            self._last_ack_fut = retry
            retry.add_done_callback(lambda rf, bb=b: self._on_ack_done(bb, rf))
            return
        # EWMA 学习确认盘服务时间（自适应策略使用）
        self._observe_ack_latency(f)
        self._after_ack(b, True, None)
        self._try_publish_acks()

    def _observe_ack_latency(self, f: Future) -> None:
        # 从磁盘统计里取最近一条 ack 记录
        recs = self.q.ack_disk.stats
        if recs:
            r = recs[-1]
            svc = r.service_ms
            old = getattr(self, "_ack_ewma", None)
            alpha = self.cfg.ack_ewma_alpha
            self._ack_ewma = svc if old is None else alpha * svc + (1 - alpha) * old

    def _after_ack(self, b: Barrier, ok: bool,
                   exc: Optional[BaseException]) -> None:
        self.q.resolve_acks(b, ok=ok, exc=exc)
        if ok:
            b.ack_published = True
            self.q.flight.pop(b.bid, None)
            # 本屏障确认边收尾，后面的屏障可能已满足 D→A 依赖，继续推进
            self._try_publish_acks()

    # ---- 崩溃 ----
    def on_crash(self) -> None:
        if self._linger_timer is not None:
            self._linger_timer.cancel()
            self._linger_timer = None

    # ---- 可观测钩子（replay 的崩溃锚点通过子类/属性覆盖） ----
    def hook_data_fsynced(self, b: "Barrier") -> None:
        pass

    def hook_barrier_published(self, b: "Barrier") -> None:
        pass

    def hook_ack_fsynced(self, b: "Barrier") -> None:
        pass


class UnifiedBarrierScheduler(BaseScheduler):
    """统一大批量：同一时刻只有一个在飞屏障。

    数据 flush 与确认 flush 绑在同一批里顺序推进；确认盘上的慢 fsync
    会让整个屏障无法收尾，新到达的短请求只能在客户端侧等待新屏障
    （在飞屏障未关闭、且确认反压时 send 本身被阻塞在队列外），
    直接复现"慢盘拖住所有短请求"。
    """

    policy_name = "unified"

    def __init__(self, q: PersistentQueue, cfg: Optional[SchedConfig] = None):
        super().__init__(q, cfg or SchedConfig())
        self._barrier_active = False
        self._cur: Optional[Barrier] = None

    def _ensure_barrier(self) -> Barrier:
        if self._cur is None:
            self._cur = self.q.begin_barrier()
            self._barrier_active = True
            self._arm_linger(self._cur)
        return self._cur

    def _arm_linger(self, b: Barrier) -> None:
        self._linger_timer = self.clock.schedule(
            self.cfg.linger_ms, lambda: self._linger_fire(b))

    def _linger_fire(self, b: Barrier) -> None:
        self._linger_timer = None
        if self._cur is b and b is self.q.open_barrier and b.send_seqs + b.ack_seqs:
            self._close_and_flush(b)

    def _close_and_flush(self, b: Barrier) -> None:
        if self.q.open_barrier is b:
            self.q.close_barrier()
        if self._linger_timer is not None:
            self._linger_timer.cancel()
            self._linger_timer = None
        self._cur = None
        self._barrier_active = False
        self._start_data_flush(b)
        # 屏障收尾后立刻检查能否开下一个（由 pump 驱动，这里无需手动）

    def send(self, payload: bytes) -> tuple:
        b = self._ensure_barrier()
        seq, fut = self.q.send(payload, barrier=b)
        if len(b.send_seqs) + len(b.ack_seqs) >= self.cfg.max_batch:
            self._close_and_flush(b)
        return seq, fut

    def acknowledge(self, seq: int) -> Future:
        b = self._ensure_barrier()
        fut = self.q.acknowledge(seq, barrier=b)
        if len(b.send_seqs) + len(b.ack_seqs) >= self.cfg.max_batch:
            self._close_and_flush(b)
        return fut

    def drain(self) -> None:
        # 先把可能还开着的屏障关掉，再跑事件循环
        if self._cur is not None and self.q.open_barrier is self._cur:
            self._close_and_flush(self._cur)
        while self.clock.pump():
            pass
        # 事件循环静止后，flight 应已清空
        assert not self.q.flight, f"drain left barriers: {list(self.q.flight)}"


class AdaptiveBarrierScheduler(BaseScheduler):
    """自适应屏障：小批次流水线 + 确认水位反压 + EWMA 自适应批大小。

    * 屏障达到动态 target_batch 或 linger 即关闭并立即开新屏障，
      多个数据 fsync 在数据盘排队、乱序完成；
    * 确认边严格按 bid 次序提交到确认盘（慢的确认 fsync 只阻塞后续
      确认，不阻塞新数据的 send 成功路径）；
    * 在飞且未发布确认的屏障数达到 ack_high_watermark 时反压，
      避免确认盘无限滞后；
    * target_batch 随确认盘 EWMA 服务时间伸缩：
      target = clamp(round(ack_target_ms / per_msg_ack_cost 下限保护),
                     min_batch, max_adaptive_batch)，
      实测上一次屏障大小也参与修正，慢盘 → 大批量少 fsync，
      快盘 → 小批量低等待。
    """

    policy_name = "adaptive"

    def __init__(self, q: PersistentQueue, cfg: Optional[SchedConfig] = None):
        super().__init__(q, cfg or SchedConfig())
        self._cur: Optional[Barrier] = None
        self._ack_ewma: Optional[float] = None
        self._data_ewma: Optional[float] = None
        self.target_batch = cfg.target_batch if cfg else 32
        self.current_linger = (cfg.linger_ms if cfg else 2.0)
        self.barrier_sizes: List[int] = []
        self.target_trace: List[tuple] = []

    # ---- 自适应批大小 ----
    def _adapt_target(self) -> int:
        if self._ack_ewma is None:
            return self.target_batch
        # 慢确认盘（EWMA 大）→ 放大批次，让单次 ack fsync 摊更多消息；
        # 快盘 → 缩小批次，降低短请求等待
        scaled = self.target_batch * (self._ack_ewma / self.cfg.ack_target_ms)
        target = int(round(scaled))
        target = max(self.cfg.min_batch,
                     min(self.cfg.max_adaptive_batch, target))
        # 平滑，避免抖动
        self.target_batch = max(1, (self.target_batch + target) // 2)
        # linger 跟随数据盘服务时间：至少覆盖一次数据 fsync，
        # 避免屏障在攒满前被过短的定时器切碎
        if self._data_ewma is not None:
            self.current_linger = max(
                self.cfg.linger_ms,
                min(4.0 * self.cfg.linger_ms, 1.5 * self._data_ewma))
        self.target_trace.append(
            (self.clock.now, self.target_batch, self.current_linger,
             self._ack_ewma or 0.0, self._data_ewma or 0.0))
        return self.target_batch

    def _observe_data_latency(self, svc_ms: float) -> None:
        alpha = self.cfg.ack_ewma_alpha
        self._data_ewma = (svc_ms if self._data_ewma is None
                           else alpha * svc_ms + (1 - alpha) * self._data_ewma)

    def hook_data_fsynced(self, b: Barrier) -> None:
        recs = self.q.data_disk.stats
        if recs:
            self._observe_data_latency(recs[-1].service_ms)

    def _unpublished_count(self) -> int:
        return sum(1 for b in self.q.flight.values() if not b.ack_published)

    def _maybe_close(self, b: Barrier) -> None:
        if len(b.send_seqs) + len(b.ack_seqs) < self.target_batch:
            return
        # 确认水位反压：未发布确认的在飞屏障达到上限时，不关闭当前屏障，
        # 让后续消息继续并入这一批 —— 慢确认盘下屏障自然变大、
        # 在飞屏障数有界，而不是无限堆叠小屏障。linger 到期仍会强制关闭。
        if self._unpublished_count() >= self.cfg.ack_high_watermark:
            return
        self._close_and_flush(b)
        self._adapt_target()

    def _ensure_barrier(self) -> Barrier:
        if self._cur is None:
            self._cur = self.q.begin_barrier()
            self._arm_linger(self._cur)
        return self._cur

    def _arm_linger(self, b: Barrier) -> None:
        self._linger_timer = self.clock.schedule(
            self.current_linger, lambda: self._linger_fire(b))

    def _linger_fire(self, b: Barrier) -> None:
        self._linger_timer = None
        if self._cur is b and b is self.q.open_barrier and (b.send_seqs or b.ack_seqs):
            # 反压生效时不关闭，重新挂一个 linger 等待水位回落
            if self._unpublished_count() >= self.cfg.ack_high_watermark:
                self._arm_linger(b)
                return
            self._close_and_flush(b)

    def _close_and_flush(self, b: Barrier) -> None:
        if self.q.open_barrier is b:
            self.q.close_barrier()
        if self._linger_timer is not None:
            self._linger_timer.cancel()
            self._linger_timer = None
        self.barrier_sizes.append(len(b.send_seqs) + len(b.ack_seqs))
        self._cur = None
        self._start_data_flush(b)

    def send(self, payload: bytes) -> tuple:
        b = self._ensure_barrier()
        seq, fut = self.q.send(payload, barrier=b)
        self._maybe_close(b)
        return seq, fut

    def acknowledge(self, seq: int) -> Future:
        b = self._ensure_barrier()
        fut = self.q.acknowledge(seq, barrier=b)
        self._maybe_close(b)
        return fut

    def drain(self) -> None:
        if self._cur is not None and self.q.open_barrier is self._cur:
            self._close_and_flush(self._cur)
        while self.clock.pump():
            pass
        assert not self.q.flight, f"drain left barriers: {list(self.q.flight)}"


POLICIES = {
    "unified": UnifiedBarrierScheduler,
    "adaptive": AdaptiveBarrierScheduler,
}


def make_scheduler(policy: str, q: PersistentQueue,
                   cfg: Optional[SchedConfig] = None) -> BaseScheduler:
    return POLICIES[policy](q, cfg)
