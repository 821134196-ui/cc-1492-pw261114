"""确定性样本工作负载。

两类流量混合：

* **短请求**：按固定种子的泊松过程到达的小消息（默认 64B），
  用来观察慢盘对短请求等待的拖累；
* **大批量突发**：指定时刻涌入的大消息批次（默认 8KiB × N），
  用来对比统一大批量与自适应屏障的批内推进差异。

工作负载是一份"脚本"（:class:`Op` 列表，带计划到达时刻），
可以原样重放任意次；崩溃恢复后未完成的发送由 replay 层按原 payload 重试。
"""
from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Callable, List, Optional, Tuple


@dataclass(frozen=True)
class Op:
    time_ms: float
    kind: str           # "send" / "ack"
    payload: Optional[bytes] = None
    seq: Optional[int] = None     # ack 使用
    tag: str = ""                 # "short" / "burst" / "retry"


class Workload:
    def __init__(self, seed: int = 20261208):
        self.rng = random.Random(seed)
        self.ops: List[Op] = []

    # ---- 生成 ----
    def poisson_sends(self, n: int, rate_per_ms: float,
                      size: int = 64, start_ms: float = 0.0,
                      tag: str = "short") -> None:
        t = start_ms
        for i in range(n):
            # 指数到达间隔
            t += self.rng.expovariate(rate_per_ms)
            payload = (f"short:{i:06d}:".encode() + b"x" * size)[:size + 16]
            self.ops.append(Op(time_ms=round(t, 4), kind="send",
                               payload=payload, tag=tag))

    def burst(self, at_ms: float, n: int, size: int = 8 * 1024,
              tag: str = "burst") -> None:
        for i in range(n):
            payload = (f"{tag}:{at_ms}:{i:05d}:".encode() + b"y" * size)[:size + 24]
            self.ops.append(Op(time_ms=at_ms, kind="send",
                               payload=payload, tag=tag))

    def add_ack(self, at_ms: float, seq: int) -> None:
        self.ops.append(Op(time_ms=round(at_ms, 4), kind="ack", seq=seq))

    def finalize(self) -> List[Op]:
        self.ops.sort(key=lambda o: (o.time_ms, 0 if o.kind == "send" else 1))
        return self.ops

    def sends(self) -> List[Op]:
        return [o for o in self.ops if o.kind == "send"]

    def duration_ms(self) -> float:
        return max((o.time_ms for o in self.ops), default=0.0)


def default_sample(short_n: int = 400, short_rate_per_ms: float = 0.5,
                   bursts: Optional[List[Tuple[float, int]]] = None,
                   ack_delay_ms: float = 6.0) -> Workload:
    """标准样本：400 短请求（每 2ms 一条）+ 两个大批量突发。

    ack 由执行器在 send 成功后 ack_delay_ms 自动注入，
    这样崩溃重放时重试成功的消息仍会走到确认，语义自洽。
    """
    wl = Workload()
    wl.poisson_sends(short_n, short_rate_per_ms)
    for at, n in (bursts or [(60.0, 120), (260.0, 160)]):
        wl.burst(at, n)
    wl.finalize()
    wl.ack_delay_ms = ack_delay_ms  # type: ignore[attr-defined]
    return wl
