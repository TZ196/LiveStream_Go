---
name: database-migration
description: 新增数据库结构版本、审查旧库升级、迁移中断或启动版本不匹配时使用。
---

# 让独立迁移可核对、可停止、可恢复

1. 只读核对目标库身份、实际结构与 `schema_migrations` 连续成功记录，对照 [RequiredSchemaVersion](../../../backend/internal/database/mysql.go) 和[运行器](../../../backend/migrations/migrate.go)。不从历史报告推断本机版本。高于程序、记录断档或结构不符先停止并查明原因。
2. 提交方案说明旧数据含义、空值或回填、锁表和空间成本、停写窗口、旧二进制兼容性、备份与恢复步骤。结构变更须获明确授权。写迁移与执行生产迁移分别授权。
3. 仿照 [V9 接收时间](../../../backend/migrations/000009_danmaku_received_at.go) 在 migrations 追加下一个版本，接入运行器并同步要求版本。保留成功记录和历史 Go 迁移。沿用同连接迁移锁、成功后记账和失败停止，禁止在 API 或 Worker 启动时自动迁移。
4. 先核对[启动说明](../../../docs/deployment.md#启动-mysql-和后端)和隔离配置，才在 backend 用 `go run ./cmd/migrate`。MySQL DDL 可能部分生效，失败时保留现场，核对实际对象后给出前向修复或经授权的恢复方案。禁止伪造成功行、删库重跑或假定全程事务回滚。

**验收** 分别验证空库、带历史数据的旧库、重复运行、并发抢锁、失败中断和应用拒绝错误版本。记录前后版本、索引和数据核对。参见[迁移边界](../../../docs/design/database.md#迁移与版本)。
