# 互动接受、实时展示和历史分开推进

**现行，适用于两条互动链路。** 如改为同步落库确认、引入新的提交协议或合并消费组，须评审兼容性并在此标明替代设计。

## 为什么分开

页面需要及时反馈，数据库失败时又要保留补写依据。[点赞入口](../../../backend/internal/likes/service.go)和[弹幕入口](../../../backend/internal/danmaku/service.go)在发布前保护原请求。Broker 确认后才返回接受。API 用各自的实时组处理观众可见结果，[最近缓存组](../../../backend/internal/danmaku/recent_consumer.go)独立维护查询窗口，Worker 负责持久化。

这样缓存写入延迟无需成为广播的同步等待，Worker 也能在 Redis 故障期间继续处理已发布事件。代价是页面、缓存和历史可能暂时不同步，需要分别观测进度和恢复。

## 其他方案与影响

请求内直接双写 Redis 和 MySQL 会引入一个成功、另一个失败的处理问题。让实时组同步等缓存与持久化会扩大单项故障的影响。现有两类进程各自持有消费进度，仍共享基础设施，无法据此推断故障完全隔离。

[点赞事务](../../../backend/internal/likes/persistence_batch.go)以 inbox 和明细核对身份，[弹幕事务](../../../backend/internal/danmaku/persistence_batch.go)以消息唯一性和内容核对。提交失败可能重放。客户端保留原请求，排障要区分接受、可见和落盘。新增消费路径先说明可重复处理的条件。

依据为[事件契约](../../../docs/design/kafka-events.md)、[恢复规则](../../../docs/design/reliability.md)、[批量隔离实测](../../../docs/verification/reports/worker-batch-persistence.md)与[Redis 停机期间的追平记录](../../../docs/verification/reports/like-recovery.md)。
