---
name: database-design
description: 审查或优化 MySQL 表、GORM 查询、索引、锁等待、分页和事务边界时使用。实际变更结构另走迁移流程。
---

# 用业务约束和执行计划核对 MySQL

1. 对照[数据设计](../../../docs/design/database.md)、[迁移](../../../backend/migrations)及调用方，明确业务唯一键、字段空值、时间精度、排序稳定性和冲突语义。已部署结构只根据目标环境的只读核验确认。
2. 追踪实际 GORM 生成的查询和绑定类型。在隔离库用代表性数据检查 `SHOW CREATE TABLE`、`SHOW INDEX`、`EXPLAIN`。记录行数分布、候选索引、实际访问、排序及扫描量。`EXPLAIN ANALYZE` 会执行语句，仅对获准的安全读查询使用。
3. 例如[当前场次查询](../../../backend/internal/room/repository.go)按房间和结束时间筛选，[唯一约束](../../../backend/migrations/000004_create_sessions_likes.go)在生成列上。用同房历史场次递增的数据比较计划，禁止仅凭索引存在推断命中。
4. 标出事务写入顺序、锁对象、持锁外部调用、池等待和超时。看[点赞批次](../../../backend/internal/likes/persistence_batch.go)或[弹幕批次](../../../backend/internal/danmaku/persistence_batch.go)时，同时核对重复、冲突隔离和检查点。禁止吞掉唯一键错误后无条件推进。

**验收** 比较相同数据上的结果集、边界页、并发写及执行计划。说明索引的写入和空间代价。涉及结构时先提供兼容方案并获得确认，再走[迁移](../database-migration/SKILL.md)。
