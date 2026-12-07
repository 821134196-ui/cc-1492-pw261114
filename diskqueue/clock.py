"""虚拟时钟与 Future —— 整个系统的确定性事件循环。

时间单位为毫秒（ms），可以是整数或浮点。所有异步动作（磁盘 fsync、
linger 定时器、工作负载到达）都注册为带触发时刻的事件；:meth:`Clock.run`
按非递减时间顺序触发回调，因此同一份脚本在任意机器上重放结果完全一致。
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional


@dataclass
class Future:
    """单写完成占位符。回调在 :class:`Clock` 的 pump 中同步触发。"""

    clock: "Clock"
    _done: bool = False
    _ok: bool = False
    _value: Any = None
    _error: Optional[BaseException] = None
    _callbacks: List[Callable[["Future"], None]] = field(default_factory=list)
    cancelled: bool = False

    # ---- 完成端（由磁盘 / 调度器使用） ----
    def set_result(self, value: Any = None) -> None:
        if self._done or self.cancelled:
            return
        self._done, self._ok, self._value = True, True, value
        cbs = self._callbacks
        self._callbacks = []
        for cb in cbs:
            cb(self)

    def set_exception(self, exc: BaseException) -> None:
        if self._done or self.cancelled:
            return
        self._done, self._ok, self._error = True, False, exc
        cbs = self._callbacks
        self._callbacks = []
        for cb in cbs:
            cb(self)

    def cancel(self) -> bool:
        if self._done:
            return False
        self.cancelled = True
        cbs = self._callbacks
        self._callbacks = []
        for cb in cbs:
            cb(self)
        return True

    # ---- 观察端 ----
    def done(self) -> bool:
        return self._done

    def ok(self) -> bool:
        return self._done and self._ok

    def result(self) -> Any:
        if not self._done:
            raise RuntimeError("future not done")
        if self._error is not None:
            raise self._error
        return self._value

    def error(self) -> Optional[BaseException]:
        return self._error if self._done else None

    def add_done_callback(self, cb: Callable[["Future"], None]) -> None:
        if self._done or self.cancelled:
            cb(self)
        else:
            self._callbacks.append(cb)


def after_all(futures: List[Future]) -> Future:
    """聚合多个 Future：全部成功才成功；任意失败即失败（不取消其余）。"""
    clock = futures[0].clock if futures else None
    out = Future(clock)  # type: ignore[arg-type]
    if not futures:
        out.set_result(None)
        return out
    state = {"remaining": len(futures)}

    def _on(f: Future) -> None:
        if out.done() or out.cancelled:
            return
        if not f.ok():
            out.set_exception(f.error() or RuntimeError("sub-future failed"))
            return
        state["remaining"] -= 1
        if state["remaining"] == 0:
            out.set_result(None)

    for f in futures:
        f.add_done_callback(_on)
    return out


class Clock:
    """最小堆事件循环，时间只随已调度事件推进。"""

    def __init__(self) -> None:
        self._now: float = 0.0
        self._seq: int = 0
        self._heap: list = []
        self._pumping: bool = False
        self._pending_new: list = []

    @property
    def now(self) -> float:
        return self._now

    def schedule(self, delay_ms: float, cb: Callable[[], None]) -> Future:
        """在 now + delay_ms 触发一次回调，返回可取消的 Future。"""
        if delay_ms < 0:
            raise ValueError("delay must be >= 0")
        fut: Future = Future(self)

        def _fire() -> None:
            if not fut.cancelled:
                fut.set_result(None)
                cb()

        entry = (self._now + delay_ms, self._seq, _fire, fut)
        self._seq += 1
        if self._pumping:
            self._pending_new.append(entry)
        else:
            heapq.heappush(self._heap, entry)
        return fut

    def call_later(self, delay_ms: float, cb: Callable[[], None]) -> Future:
        return self.schedule(delay_ms, cb)

    def pump(self, max_events: Optional[int] = None) -> int:
        """触发所有已到期事件（含 pump 期间新注册、时刻相同的事件）。"""
        n = 0
        self._pumping = True
        try:
            while self._heap and (max_events is None or n < max_events):
                when, _, fire, fut = heapq.heappop(self._heap)
                if fut.cancelled:
                    continue
                self._now = when
                fire()
                n += 1
                if self._pending_new:
                    for e in self._pending_new:
                        heapq.heappush(self._heap, e)
                    self._pending_new.clear()
        finally:
            self._pumping = False
        return n

    def advance(self, delta_ms: float) -> int:
        """推进虚拟时间并触发截止时刻 <= new_now 的事件。"""
        deadline = self._now + delta_ms
        n = 0
        self._pumping = True
        try:
            while self._heap and self._heap[0][0] <= deadline:
                when, _, fire, fut = heapq.heappop(self._heap)
                if fut.cancelled:
                    continue
                self._now = when
                fire()
                n += 1
                if self._pending_new:
                    for e in self._pending_new:
                        heapq.heappush(self._heap, e)
                    self._pending_new.clear()
        finally:
            self._pumping = False
        self._now = max(self._now, deadline)
        return n

    def next_event_at(self) -> Optional[float]:
        for when, _, _, fut in self._heap:
            if not fut.cancelled:
                return when
        return None

    def pending(self) -> int:
        return sum(1 for _, _, _, fut in self._heap if not fut.cancelled)
