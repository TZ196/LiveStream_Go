# LiveStream 文档导航

当前维护 V1.1 设计基线。设计解释预期行为，[项目状态](status.md)标出实现范围和剩余问题，[后端源码导航](../backend/ARCHITECTURE.md)按实际调用链展开。建议先了解房间与开播场次，再按需要查协议和故障处理。

| 目的 | 阅读入口 |
| --- | --- |
| 本机运行与升级 | [环境、启动和数据兼容](deployment.md) |
| 继续开发 | [阶段与 REF/ISSUE 对照](development-plan.md) · [参考源码审查](reviews/live-stream-danmaku-review.md) |
| AI 辅助开发 | [工程规则](../AGENTS.md) · [技能目录](../.agents/skills) · [进程与数据流](../.agents/notes/architecture/runtime.md) · [双工具验证](ai-coding.md) |
| 准备面试 | [项目问答](interview-project.md) · [连接归属与在线人数](interview-ws-presence.md) |

## 设计索引

| 文档 | 唯一维护的内容 |
| --- | --- |
| [需求规格](design/requirements.md) | 业务范围、需求编号与完成条件 |
| [领域模型](design/domain-model.md) | 权限、房间状态、点赞和在线连接数口径 |
| [系统架构](design/architecture.md) | 进程、模块分工、依赖与资源边界 |
| [HTTP 接口](design/api-spec.md) | HTTP 请求响应、鉴权、分页与错误码 |
| [WebSocket 协议](design/websocket-protocol.md) | 握手、消息字段、心跳与连接生命周期 |
| [Kafka 事件](design/kafka-events.md) | 事件格式、分区、消费组与位移提交 |
| [数据设计](design/database.md) | MySQL 表、约束、索引、Redis 键与迁移 |
| [可靠性设计](design/reliability.md) | 幂等、接受确认、故障分类与计数恢复 |

## 验证记录

[验证计划](verification/plan.md)定义方法。以下记录按各自的日期、环境和证据范围解读。

- [P1a：工程骨架](verification/reports/p1a.md)
- [P1b：数据库与用户认证](verification/reports/p1b.md)
- [P2：房间管理及主干合并复查](verification/reports/p2.md)
- [Kafka 点赞 Producer 基础验证](verification/reports/kafka-producer.md)
- [点赞链路阶段验证](verification/reports/likes-chain.md)
- [批量点赞与两组消费的历史验证](verification/reports/batched-likes.md)
- [场次点赞榜与历史补建验证](verification/reports/like-leaderboard.md)
- [点赞锁等待、Kafka 分区交接与重放验证](verification/reports/like-lock-rebalance.md)
- [本地短时负载工具与采样结果](verification/reports/soak-tool.md)
- [Backend 精简重构与点赞回归](verification/reports/backend-refactor.md)
- [点赞 Redis 正常重启与异常恢复](verification/reports/like-recovery.md)
- [弹幕、AC 审核与双业务隔离](verification/reports/danmaku.md)
- [直播连接归属与在线人数](verification/reports/ws-presence.md)
- [最近弹幕缓存与服务端时间](verification/reports/recent-danmaku.md)
- [后端超时边界、退出验证与面试回答](verification/reports/backend-timeouts.md)
- [Worker 批量持久化交付与检查边界](verification/reports/worker-batch-persistence.md)
- [后端结构调整与四种互动开关的行为对照](verification/reports/backend-structure.md)

## 维护约定

业务定义和边界在对应设计中维护。变更同步验收与受影响引用，报告保留执行证据和限制，状态页只保留当前摘要。[Notes](../.agents/notes)记录跨模块取舍与经验，引用设计和证据。原决策被替代时标明新依据，避免重复维护协议字段。
