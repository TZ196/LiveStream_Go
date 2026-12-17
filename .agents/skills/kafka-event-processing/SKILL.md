---
name: kafka-event-processing
description: 实现或排查点赞和弹幕事件、分区顺序、消费积压、重放、再均衡、批量落库或异常隔离时使用。
---

# 按消费组证明事件处理进度

1. 对照[事件契约](../../../docs/design/kafka-events.md)列出 Topic、Key、版本、分区、所属进程和消费组。点赞从 [Submit](../../../backend/internal/likes/service.go) 固定原请求数量，弹幕从[准入](../../../backend/internal/danmaku/service.go)追踪冻结事件。区分 request_id 和 event_id，Broker 未确认时保留未知结果和原身份。
2. 在 [API](../../../backend/cmd/api) 查 live-realtime、danmaku-realtime、danmaku-recent-cache，各自核对投影、分发、缓存成功条件。到 [Worker](../../../backend/cmd/worker) 分别查 live-persistence 与 danmaku-persistence。禁止用一组的提交证明另一组已完成。
3. 记录同一 Topic 身份下各分区的日志起点、末端、组提交位置、Redis 进度或 MySQL 检查点。区分未提交与显式位置 0。Worker 先提交包含正常结果、已证明的异常和检查点的事务，再提交连续完成位移。数据库成功但 Kafka 提交失败时，先通过本组的身份、日志范围和检查点校验，才可幂等重放。禁止跨越缺口、把临时故障当永久坏消息或私自重置消费组。
4. 列出有界重试、退避、分区撤销和退出时未完成批次的去向。弹幕启动受阻先查 [OpenConsumerGroup](../../../backend/internal/danmaku/kafka_consumer.go) 的日志范围和空分区处理，再按组核对 [Redis 进度](../../../backend/internal/danmaku/requests.go) 或 [SQL 检查点](../../../backend/internal/danmaku/persistence.go)。保留[首次提交缺失](../../notes/lessons-learned/replay.md)的现场。变更分区策略或事件契约须评估旧数据并先获确认。

**验收** 用隔离 Topic 复现同号冲突、同事件重放、SQL 故障、事务后提交前退出、再均衡。核对每分区位移、唯一业务结果和隔离依据。参照[批量验证](../../../docs/verification/reports/worker-batch-persistence.md)，不以积压归零单独判定成功。
