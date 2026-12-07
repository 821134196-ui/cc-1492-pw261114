# 双磁盘本地持久队列：依赖感知的批量落盘调度

数据段（data segment）与确认表（ack table）分别落在**两块独立磁盘**上。
核心目标：一次确认落盘前，它覆盖的数据都已可恢复；并对比两种批量落盘
调度策略在慢盘 / 故障下的等待与吞吐差异。

所有时间由确定性**虚拟时钟**驱动，同一份样本脚本在任意机器上重放结果
完全一致；成功的 fsync 写入真实文件，因此崩溃恢复是对真实字节的校验。

## 目录结构

```
diskqueue/
  clock.py     虚拟时钟 + Future（确定性事件循环，单位 ms）
  simdisk.py   模拟磁盘：单服务器队列、慢窗口/卡顿、fsync 失败、掉电
  datalog.py   数据段日志：仅追加帧、CRC、段滚动、单一在飞 flush 链
  acktable.py  确认表：双槽原子发布 + fsync，崩溃后至少一个槽完整
  queue.py     持久队列 + 屏障 Barrier（data→ack 依赖 DAG）
  scheduler.py 统一大批量 / 自适应屏障 两种调度器
  workload.py  确定性样本（泊松短请求 + 大批量突发）
  replay.py    故障注入、崩溃重放、at-least-once 重试、不变量校验
  bench.py     等待 / 吞吐基准
  report.py    Markdown + CSV 报告
scripts/demo.py  一键：测试 → 故障重放 → 基准
tests/         19 个单元 / 端到端测试
```

## 持久化与恢复不变量

1. **send 成功 ⇒ 数据已 fsync**。send 的 Future 只在数据盘 fsync 成功后
   完成，回调里立刻回读真实文件校验帧与 payload 一致。
2. **确认先于数据不可能发生（D→A 依赖边）**。确认表的一次 fsync 提交时，
   它覆盖的所有 seq 的数据帧必然已经在数据盘成功 fsync。审计会检查确认表
   引用的每个 seq 都有对应数据帧。
3. **确认表双槽原子发布**。第 g 代整体重写槽 `g%2` 并 fsync，槽头带代数与
   CRC；任何时刻掉电至少一个槽完整，恢复取代数最大的有效槽，水位始终是
   合法前缀。
4. **崩溃后不丢已报告成功的写入**。重启扫描数据段、截断尾部半帧，按确认表
   水位生成重投递集合；未拿到成功的 send 用原 payload at-least-once 重投。

## 慢盘为什么拖住所有短请求

每块 `SimDisk` 是**单服务器队列**：一次 fsync 从提交到完成独占磁盘，后续
请求（哪怕几十字节的短请求）必须排队。慢窗口放大服务时间、卡顿
（`schedule_stall`）直接占用服务器，队头阻塞是自然涌现的，而非特判。

## 两种调度策略

| | 统一大批量 `UnifiedBarrierScheduler` | 自适应屏障 `AdaptiveBarrierScheduler` |
|---|---|---|
| 在飞屏障 | 同时只有一个，data 与 ack 绑定 | 小屏障流水线，多个 data fsync 排队乱序完成 |
| 确认发布 | 随屏障收尾，受慢确认盘直接拖累 | 严格按屏障 id 次序，但与数据落盘解耦 |
| 批大小 | 固定 `max_batch` / `linger` | EWMA 学习确认盘服务时间，慢盘→大批量少 fsync |
| linger | 固定 | 跟随数据盘 EWMA 自适应，避免屏障被定时器切碎 |
| 反压 | 无（单屏障天然有界） | 未发布确认屏障达 `ack_high_watermark` 时并入当前批 |
| 确认 fsync 数 | 较多且与盘速无关 | 快盘更多（小批）、慢盘显著更少（EWMA 放大批次） |
| 代价 | 慢确认盘队头阻塞，整体停滞、排空极慢 | 慢盘/卡顿下稳态 send 等待与尾延迟上升，换取吞吐与快速排空 |

确认边在两个策略里都**串行化**（同一时刻只允许一个 ack fsync），并按屏障
id 次序发布，因此确认表水位永远代表合法前缀。

### 数据落盘的单一在飞 flush 链

`DataLog` 全局只维护一条 flush 链：多个屏障的 flush 调用把脏段快照追加到
同一串行链尾。段 fsync 失败时脏页进入该 VFile 的重放缓冲，原地重新武装、
重试成功才推进链。这杜绝了两条链并发操作同一段重放缓冲、导致某个 Future
在数据真正落盘前提前完成的竞态。

## 故障注入与重放

`ReplayRunner` 支持：

- `add_fsync_fail(disk, nth)`：第 nth 次 fsync 返回 EIO（磁盘存活，仅本次
  不生效，脏页转入重放缓冲，由上层重试）；
- `add_crash(anchor, nth)`：在第 nth 个锚点（`data-fsync` / `ack-fsync` /
  `send-ok` / `barrier-close`）事件后两块盘同时掉电，在途 Future 全部取消，
  然后从真实文件重建并重放；
- `add_slow_window` / `add_stall`：慢盘窗口与卡顿。

## 运行

```bash
# 测试
python3 -I -m unittest discover -t . -s tests -v

# 一键演示，产出 results/ 下的 Markdown + CSV
python3 -I scripts/demo.py --out results
```

## 结果摘要

**正确性（`results/faults/faults.md`）**：8 类场景 × 2 策略 = 16 次重放，
**零违规**。fsync 失败由重放缓冲原地重试；崩溃后按确认表水位重投递
（如 `crash-ack-fsync` 水位滞后重投 56 条、`crash-data-fsync` 仅在途 3 条），
未成功的 send 按原 payload 重投，符合 at-least-once 语义。

**性能（`results/bench/benchmark.md`，完成单位 ms）**：

| 场景 | 完成 统一→自适应 | 吞吐 msg/s 统一→自适应 | 确认 fsync 统一→自适应 |
|---|---|---|---|
| balanced | 1269.8 → 1269.8 | 756 → 756 | 270 → 318 |
| slow-ack | 2373.1 → 1311.1 | 405 → 732 | 270 → 146 |
| slow-window | 1537.2 → 1269.8 | 624 → 756 | 270 → 116 |
| saturated | 1801.7 → 706.2 | 999 → 2549（约 2.55×） | 204 → 74 |

- 正常盘两者吞吐与完成时间相同，自适应靠更小批次把 p95 send 等待从
  38.9ms 降到 22.6ms，代价是确认 fsync 略多（318 vs 270）。
- 慢确认盘 / 饱和负载下，统一策略被队头阻塞拖垮（slow-ack 排空 1150ms、
  saturated 排空 1186ms）；自适应把数据持久化与确认解耦，EWMA 放大批次、
  反压限制在飞屏障数，排空压到 ~90ms、饱和吞吐约 2.55×。
- 权衡是**稳态等待而非吞吐**：慢盘下自适应的 p95 send 等待略升
  （slow-ack 44.9ms vs 38.9ms），`stall` 场景因数据盘自身慢 8 倍、300ms
  卡顿期间小屏障排队，p95 达 210ms（统一 38.9ms）——它用可接受的单请求
  等待换取整体不被慢确认盘卡死。
