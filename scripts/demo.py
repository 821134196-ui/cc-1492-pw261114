#!/usr/bin/env python3
"""端到端演示：单元测试 + 故障重放正确性 + 等待/吞吐基准，产出报告。

用法（在仓库根目录）：
    python3 scripts/demo.py --out results
"""
from __future__ import annotations

import argparse
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from diskqueue import report  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="results", help="报告输出目录")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    print("== 1/3 单元测试 ==")
    loader = unittest.TestLoader()
    suite = loader.discover(
        os.path.join(os.path.dirname(os.path.dirname(__file__)), "tests"),
        top_level_dir=os.path.dirname(os.path.dirname(__file__)))
    res = unittest.TextTestRunner(verbosity=1).run(suite)
    if not res.wasSuccessful():
        print("单元测试失败，终止。")
        return 1

    print("\n== 2/3 故障注入与样本重放 ==")
    fault_md, fault_rows, all_clean = report.run_fault_report(
        os.path.join(args.out, "faults"))
    print(fault_md)

    print("\n== 3/3 等待与吞吐基准 ==")
    bench_md, bench_rows, _raw = report.run_benchmark_report(
        os.path.join(args.out, "bench"))
    print(bench_md)

    print(f"\n报告已写入 {args.out}/ (Markdown + CSV)")
    return 0 if all_clean else 2


if __name__ == "__main__":
    raise SystemExit(main())
