# 故障注入与样本重放：正确性报告

每个场景对两种策略各重放一次；校验三个不变量：
1) 报告成功的 send 帧在真实数据文件中且 payload 一致；
2) 确认表引用的每个 seq 都有对应数据帧（D→A 依赖）；
3) 确认水位单调且不超过最大持久化 seq。

| 场景 | 策略 | 崩溃次数 | fsync失败 | 重投递 | 重试send | 确认数 | 最终水位 | 违规 |
|---|---|---|---|---|---|---|---|---|
| clean | unified | 0 | 0 | 0 | 0 | 84 | 84 | 0 |
| clean | adaptive | 0 | 0 | 0 | 0 | 84 | 84 | 0 |
| data-fsync-fail | unified | 0 | 1 | 0 | 0 | 84 | 84 | 0 |
| data-fsync-fail | adaptive | 0 | 1 | 0 | 0 | 84 | 84 | 0 |
| ack-fsync-fail | unified | 0 | 1 | 0 | 0 | 84 | 84 | 0 |
| ack-fsync-fail | adaptive | 0 | 1 | 0 | 0 | 84 | 84 | 0 |
| both-fsync-fail | unified | 0 | 2 | 0 | 0 | 84 | 84 | 0 |
| both-fsync-fail | adaptive | 0 | 2 | 0 | 0 | 84 | 84 | 0 |
| crash-data-fsync | unified | 1 | 0 | 3 | 1 | 85 | 85 | 0 |
| crash-data-fsync | adaptive | 1 | 0 | 3 | 1 | 85 | 85 | 0 |
| crash-ack-fsync | unified | 1 | 0 | 56 | 0 | 84 | 84 | 0 |
| crash-ack-fsync | adaptive | 1 | 0 | 56 | 0 | 84 | 84 | 0 |
| crash-send-ok | unified | 1 | 0 | 3 | 0 | 84 | 84 | 0 |
| crash-send-ok | adaptive | 1 | 0 | 3 | 0 | 84 | 84 | 0 |
| crash-barrier-close | unified | 1 | 0 | 57 | 1 | 85 | 85 | 0 |
| crash-barrier-close | adaptive | 1 | 0 | 57 | 1 | 85 | 85 | 0 |

**全部场景通过：是**
