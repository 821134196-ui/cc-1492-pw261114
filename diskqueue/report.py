"""汇总基准与故障重放结果，产出 Markdown 报告与 CSV。"""
from __future__ import annotations

import csv
import os
from typing import Dict, List

from . import bench
from .bench import disk_queue_stats, summarize
from .replay import ReplayResult


def write_csv(rows: List[dict], path: str) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def run_benchmark_report(base_dir: str) -> tuple:
    """跑全部基准场景，返回 (markdown, csv_rows, raw)。"""
    raw = bench.run_all(base_dir)
    rows: List[dict] = []
    lines: List[str] = []
    lines.append("# 双磁盘持久队列：基准对比报告\n")
    lines.append("虚拟时钟，单位 ms；同一份确定性工作负载（600 短请求 + "
                 "两个大批量突发，共 960 条消息）在两种调度策略下重放。\n")

    header = ("| 场景 | 策略 | 完成ms | 排空ms | 吞吐 msg/s | 排空速率/s | "
              "等待p50 | 等待p95 | 等待max | 数据fsync | 确认fsync | 违规 |")
    sep = "|" + "---|" * 11
    lines.append(header)
    lines.append(sep)
    for case, policies in raw.items():
        for policy, r in policies.items():
            s = summarize(r)
            lines.append(
                f"| {case} | {policy} | {s['finish_ms']:.1f} | {s['drain_ms']:.1f} | "
                f"{s['throughput_msg_s']:.0f} | {s['drain_msg_s']:.0f} | "
                f"{s['wait_p50']:.2f} | {s['wait_p95']:.2f} | "
                f"{s['wait_max']:.2f} | "
                f"{s['data_fsyncs']} | {s['ack_fsyncs']} | {s['violations']} |")
            row = {"case": case, "policy": policy, **s}
            rows.append(row)
        lines.append(sep)

    # 差异小结
    lines.append("\n## 关键差异（自适应相对统一）\n")
    lines.append("| 场景 | 完成ms 统一→自适应 | 排空ms 统一→自适应 | "
                 "吞吐 统一→自适应 | p95等待 统一→自适应 | 确认fsync 统一→自适应 |")
    lines.append("|---|---|---|---|---|---|")
    for case, policies in raw.items():
        u = summarize(policies["unified"])
        a = summarize(policies["adaptive"])
        lines.append(
            f"| {case} | {u['finish_ms']:.1f} → {a['finish_ms']:.1f} | "
            f"{u['drain_ms']:.1f} → {a['drain_ms']:.1f} | "
            f"{u['throughput_msg_s']:.0f} → {a['throughput_msg_s']:.0f} | "
            f"{u['wait_p95']:.2f} → {a['wait_p95']:.2f} | "
            f"{u['ack_fsyncs']} → {a['ack_fsyncs']} |")

    csv_path = os.path.join(base_dir, "benchmark.csv")
    write_csv(rows, csv_path)
    md_path = os.path.join(base_dir, "benchmark.md")
    with open(md_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    return "\n".join(lines), rows, raw


def run_fault_report(base_dir: str) -> tuple:
    """故障注入与样本重放的正确性报告。"""
    from .replay import ReplayRunner
    from .scheduler import SchedConfig
    from .workload import default_sample

    scenarios = [
        ("clean", "无故障基线", {}),
        ("data-fsync-fail", "数据盘第2次 fsync 注入 EIO",
         {"fsync_fail": ("data", 2)}),
        ("ack-fsync-fail", "确认盘第3次 fsync 注入 EIO",
         {"fsync_fail": ("ack", 3)}),
        ("both-fsync-fail", "两盘各注入一次 fsync 失败",
         {"fsync_fail2": [("data", 2), ("ack", 3)]}),
        ("crash-data-fsync", "第2次数据 fsync 后掉电",
         {"crash": ("data-fsync", 2)}),
        ("crash-ack-fsync", "第2次确认 fsync 后掉电",
         {"crash": ("ack-fsync", 2)}),
        ("crash-send-ok", "第3次 send 成功回调后掉电",
         {"crash": ("send-ok", 3)}),
        ("crash-barrier-close", "第2次屏障关闭后掉电",
         {"crash": ("barrier-close", 2)}),
    ]
    rows: List[dict] = []
    lines = ["# 故障注入与样本重放：正确性报告\n",
             "每个场景对两种策略各重放一次；校验三个不变量：",
             "1) 报告成功的 send 帧在真实数据文件中且 payload 一致；",
             "2) 确认表引用的每个 seq 都有对应数据帧（D→A 依赖）；",
             "3) 确认水位单调且不超过最大持久化 seq。\n",
             "| 场景 | 策略 | 崩溃次数 | fsync失败 | 重投递 | 重试send | "
             "确认数 | 最终水位 | 违规 |",
             "|---|---|---|---|---|---|---|---|---|"]
    all_clean = True
    for name, desc, spec in scenarios:
        for policy in ("unified", "adaptive"):
            runner = ReplayRunner(
                os.path.join(base_dir, f"fault-{name}"), policy,
                cfg=SchedConfig(target_batch=16, max_batch=64, linger_ms=1.0))
            if "fsync_fail" in spec:
                disk, nth = spec["fsync_fail"]
                runner.add_fsync_fail(disk, nth)
            if "fsync_fail2" in spec:
                for disk, nth in spec["fsync_fail2"]:
                    runner.add_fsync_fail(disk, nth)
            if "crash" in spec:
                anchor, nth = spec["crash"]
                runner.add_crash(anchor, nth)
            r = runner.run(default_sample(short_n=60, bursts=[(25, 24)]))
            ok = not r.violations
            all_clean &= ok
            lines.append(
                f"| {name} | {policy} | {r.crashes} | {r.fsync_failures} | "
                f"{r.redelivered} | {r.retried_sends} | {len(r.confirmed)} | "
                f"{r.final_watermark} | {len(r.violations)} |")
            rows.append({
                "scenario": name, "policy": policy, "crashes": r.crashes,
                "fsync_failures": r.fsync_failures,
                "redelivered": r.redelivered, "retried_sends": r.retried_sends,
                "confirmed": len(r.confirmed),
                "final_watermark": r.final_watermark,
                "violations": len(r.violations),
                "passed": ok,
            })
    lines.append(f"\n**全部场景通过：{'是' if all_clean else '否'}**")
    csv_path = os.path.join(base_dir, "faults.csv")
    write_csv(rows, csv_path)
    md_path = os.path.join(base_dir, "faults.md")
    with open(md_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    return "\n".join(lines), rows, all_clean
