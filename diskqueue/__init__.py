"""双磁盘本地持久队列：依赖感知的批量落盘调度。

子模块
------
clock      : 虚拟时钟 + Future（确定性事件循环，时间单位 ms）
simdisk    : 模拟磁盘（独立延迟 / 故障注入 / 崩溃域，真实文件持久化）
datalog    : 数据段日志（仅追加帧、滚动段、崩溃恢复）
acktable   : 确认表（双槽原子发布 + fsync，保证覆盖数据可恢复）
queue      : 持久队列（屏障 Barrier、双盘恢复、重投递）
scheduler  : 统一大批量 / 自适应屏障 两种批量落盘调度器
workload   : 确定性样本工作负载
replay     : 故障注入与样本重放、正确性不变量校验
bench      : 等待与吞吐基准
report     : 汇总 Markdown / CSV 报告
"""

__all__ = [
    "clock",
    "simdisk",
    "datalog",
    "acktable",
    "queue",
    "scheduler",
    "workload",
    "replay",
    "bench",
    "report",
]
