"""等待与吞吐基准：统一大批量 vs 自适应屏障。

每个场景跑同一确定性工作负载、同一对模拟盘，只切换调度策略，
测量：

* 完成总时长 finish_ms 与有效吞吐（消息/秒、KiB/秒）；
* send 端到端等待（提交 → 数据 fsync 成功）的 p50/p95/p99/max；
* 短请求子集的等待（慢盘拖累效应）；
* 数据盘 / 确认盘各自的 fsync 次数、队列等待与忙时；
* 自适应策略的屏障大小轨迹与目标批大小演化。
"""
from __future__ import annotations

import os
import shutil
import statistics
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .replay import ReplayResult, ReplayRunner
from .scheduler import SchedConfig
from .simdisk import SimDisk
from .workload import Workload, default_sample


def percentile(xs: List[float], p: float) -> float:
    if not xs:
        return 0.0
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    if lo == hi:
        return xs[lo]
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


@dataclass
class BenchCase:
    name: str
    description: str
    data_params: dict
    ack_params: dict
    slow_windows: List[tuple] = field(default_factory=list)   # (disk, start, end, factor)
    stalls: List[tuple] = field(default_factory=list)         # (disk, start, until_ms)
    cfg: Optional[SchedConfig] = None
    workload_builder: Optional[object] = None


def _saturated_workload() -> Workload:
    """高到达率饱和负载：1200 短请求以 2/ms 涌入 + 三个大批量突发。"""
    from .workload import Workload
    wl = Workload(seed=777)
    wl.poisson_sends(1200, rate_per_ms=2.0)
    for at, n in ((120.0, 200), (300.0, 200), (480.0, 200)):
        wl.burst(at, n)
    wl.finalize()
    return wl


def default_cases() -> List[BenchCase]:
    fast_data = dict(base_write_ms=0.15, base_fsync_ms=0.8,
                     write_per_kb=0.008, fsync_per_kb=0.015)
    normal_ack = dict(base_write_ms=0.3, base_fsync_ms=2.0,
                      write_per_kb=0.02, fsync_per_kb=0.05)
    slow_ack = dict(base_write_ms=0.6, base_fsync_ms=8.0,
                    write_per_kb=0.05, fsync_per_kb=0.12)
    # 工作负载到达横跨 0~1200ms，确认 fsync 活动持续到约 1240ms。
    # 慢窗口/卡顿覆盖处理期主体，使队头阻塞效应可测量。
    return [
        BenchCase("balanced", "双盘速度接近，无故障",
                  fast_data, normal_ack),
        BenchCase("slow-ack", "确认盘恒定慢 4 倍（fsync 8ms 基线）",
                  fast_data, slow_ack),
        BenchCase("slow-window",
                  "正常盘 + 确认盘在 t=200~1050ms 慢 12 倍的慢盘窗口，"
                  "每个确认 fsync 都在单服务器队列里排队",
                  fast_data, normal_ack,
                  slow_windows=[("ack", 200.0, 1050.0, 12.0)]),
        BenchCase("stall",
                  "确认盘在 t=350ms 卡顿至 t=650ms（300ms 卡死）；"
                  "同时数据盘在 t=400~700ms 慢 8 倍，短请求的数据 fsync "
                  "与确认一起被慢盘拖住",
                  fast_data, normal_ack,
                  slow_windows=[("data", 400.0, 700.0, 8.0)],
                  stalls=[("ack", 350.0, 650.0)]),
        BenchCase("saturated",
                  "高到达率饱和负载 + 确认盘恒定慢（fsync 8ms），系统进入"
                  "磁盘饱和区：放大批量减少 fsync 次数的效率优势在此显现",
                  fast_data, slow_ack,
                  workload_builder=_saturated_workload),
    ]


def _make_workload() -> Workload:
    # 更长的样本：600 短请求 + 两个大批量突发，处理期覆盖慢窗口
    return default_sample(
        short_n=600, short_rate_per_ms=0.5,
        bursts=[(60.0, 160), (300.0, 200)])


def run_case(case: BenchCase, base_dir: str,
             policies=("unified", "adaptive")) -> Dict[str, ReplayResult]:
    out: Dict[str, ReplayResult] = {}
    builder = case.workload_builder or _make_workload
    wl_template = builder()
    total_bytes = sum(len(o.payload or b"") for o in wl_template.ops
                      if o.kind == "send")
    for policy in policies:
        runner = ReplayRunner(
            os.path.join(base_dir, case.name), policy,
            cfg=case.cfg or SchedConfig(),
            data_params=case.data_params, ack_params=case.ack_params)
        for disk, s, e, factor in case.slow_windows:
            runner.add_slow_window(disk, s, e, factor)
        for disk, s, until in case.stalls:
            runner.add_stall(disk, s, until)
        result = runner.run(builder())
        result.total_bytes = total_bytes        # type: ignore[attr-defined]
        result.total_msgs = len(wl_template.sends())  # type: ignore[attr-defined]
        out[policy] = result
    return out


def summarize(r: ReplayResult) -> dict:
    lat = r.send_latency
    finish = max(r.finish_ms, 1e-9)
    drain_ms = max(0.0, r.finish_ms - r.last_arrival_ms)
    return {
        "finish_ms": r.finish_ms,
        "drain_ms": drain_ms,
        "throughput_msg_s": r.total_msgs / finish * 1000.0,       # type: ignore[attr-defined]
        "throughput_kib_s": r.total_bytes / 1024.0 / finish * 1000.0,  # type: ignore[attr-defined]
        "drain_msg_s": (r.total_msgs / drain_ms * 1000.0          # type: ignore[attr-defined]
                        if drain_ms > 0 else 0.0),
        "wait_p50": percentile(lat, 0.50),
        "wait_p95": percentile(lat, 0.95),
        "wait_p99": percentile(lat, 0.99),
        "wait_max": max(lat, default=0.0),
        "wait_mean": statistics.fmean(lat) if lat else 0.0,
        "data_fsyncs": r.data_ops,
        "ack_fsyncs": r.ack_ops,
        "crashes": r.crashes,
        "violations": len(r.violations),
    }


def disk_queue_stats(runner) -> dict:
    """从两块盘的操作记录提取队列等待与忙时（含慢盘拖累证据）。"""
    out = {}
    for label, disk in (("data", runner.q.data_disk),
                        ("ack", runner.q.ack_disk)):
        recs = [x for x in disk.stats if x.kind in ("data", "ack")]
        waits = [x.queue_wait_ms for x in recs]
        out[label] = {
            "n_fsync": len(recs),
            "queue_wait_p95": percentile(waits, 0.95),
            "queue_wait_max": max(waits, default=0.0),
            "busy_ms": sum(x.service_ms for x in recs),
        }
    return out


def run_all(base_dir: str) -> Dict[str, Dict[str, ReplayResult]]:
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)
    os.makedirs(base_dir, exist_ok=True)
    return {c.name: run_case(c, base_dir) for c in default_cases()}
