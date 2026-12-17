# 进度不一致时先核对同一条事件

适用于消费故障和重启排查。以下现象来自历史验证，变更处理路径后需复测。现行处置以[可靠性设计](../../../docs/design/reliability.md)为准。

## 投影已更新，位移尚未提交

[锁等待与再均衡实验](../../../docs/verification/reports/like-lock-rebalance.md#实测)曾观测到点赞写入 Redis 后等待本地锁，新成员接手并重读相同事件。普通互斥锁等待不会因 Context 到期自动终止。不能从处理函数返回超时推断前面的写入没有发生。

按 Topic 身份、消费组、分区定位，统一比较下一条位置。检查投影中的事件指纹、计划推送版本和实际收包。即使重放没有重复计数，也要单独检查页面能否获得正确快照。参见[投影逻辑](../../../backend/internal/likes/lua/project_like.lua)和[观众更新](../../../backend/internal/distribution/likes.go)。

## 看似相同的缺口可能要求停止

在弹幕实时组和持久化组中，[启动步骤](../../../backend/internal/danmaku/kafka_consumer.go)先核对日志范围。无提交（`-1`）且日志起点大于零会先因缺口停止。仅当末端为零时，才把无提交换成位置零传给后续核验。非空分区保留 `-1` 时，[持久化组](../../../backend/internal/danmaku/persistence.go)若有正的 SQL 检查点会阻断。实时组若有正的 Redis 进度，[启动核验](../../../backend/internal/danmaku/requests.go)会拒绝继续。此处仍是[TODO-06](../../../docs/status.md#待解决问题)。保存 Topic 身份、分区日志范围、提交位置和去重证据，不能套用点赞实验中的重放结果，不能直接前移位移或清空 Redis。领先区间如何核验仍待设计。

## 同号重试必须验证内容

[批量验证](../../../docs/verification/reports/worker-batch-persistence.md)中同一请求先报 3 赞再报 4 赞，后者被拒绝，原数量重试复用事件身份。另一次注入的原事件与 SQL 明细矛盾，事务停止推进。排障应同时查首个请求、原始事件、明细及隔离结果。只看冲突次数会混淆安全重试、内容冲突和证据不足。
