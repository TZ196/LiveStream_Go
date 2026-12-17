# LiveStream 当前状态

更新于 2026 年 12 月 17 日。本次更新核对源码和工程文档，业务验证沿用各报告的原始日期。[运行说明](deployment.md) · [源码导航](../backend/ARCHITECTURE.md) · [全部验证记录](README.md#验证记录)

## 当前进度

| 范围 | 已有实现与验证入口 |
| --- | --- |
| 用户与房间 | [注册登录、JWT 与刷新恢复](verification/reports/p1b.md)，[创建、筛选、结束及重开](verification/reports/p2.md)。同一房间每次开播分配独立场次 |
| 连接与页面 | 单 API 按场次统计有效账号，Redis 租约支持同账号换窗。已有[配额与人数展示](verification/reports/ws-presence.md)。直播页使用演示图，支持榜单、聊天和未知结果核对 |
| 点赞 | 500 毫秒合并点击，首次登记固定数量。实时更新场次总数、个人数与前 100 名。[投影恢复](verification/reports/like-recovery.md)及[榜单回填](verification/reports/like-leaderboard.md)有独立验证 |
| 弹幕 | [词库审核、限流、实时和持久化隔离](verification/reports/danmaku.md)。独立消费组维护[最近五分钟缓存](verification/reports/recent-danmaku.md)，每场最多 300 条。V2 事件带服务端接收时间 |
| Worker 和退出 | [两类批量事务](verification/reports/worker-batch-persistence.md)默认 500 条、50 毫秒或 1 MiB 触发，按分区提交连续位移。另有[进程退出](verification/reports/backend-timeouts.md)及[开关组合](verification/reports/backend-structure.md)记录 |
| 运行环境 | 中间件 Compose、宿主 API 与 Worker。代码要求 V9，历史隔离库已验证，当前开发库版本需运行前核对。已做[短时采样](verification/reports/soak-tool.md)，应用镜像与长时容量仍待验证 |
| 工程协作 | [AI Coding 交付与验证](ai-coding.md)覆盖共享规则、技能与工具发现。测试源码按约定只保留本地，新检出不包含这些用例 |

## 待解决问题

| 编号 | 问题与下一步 |
| --- | --- |
| TODO-01 | 旧场消息隔离已有验证。关房时在途操作何时全部完成、旧点赞如何长期查询仍待设计 |
| TODO-02 | 多实例票据共享、跨 API 广播、全局人数及严格交接时序待多实例阶段 |
| TODO-03 | 异常隔离后的自动修复、管理界面、保留期或磁盘阈值自动停写、公网长时负载尚未交付 |
| TODO-04 | 弹幕请求身份变化有五分钟保守保护。原冻结记录及 SQL 依据均缺失时，旧请求可能长期未确认。无 Outbox 保证 |
| TODO-05 | 最近缓存在 Redis 重启、持续故障、并发恢复、浏览器滚动、缓存组日志过期下仍待验证。整体 Redis 容量与负载尚未测量 |
| TODO-06 | 弹幕实时组在 Redis 有正进度而 Kafka 缺首次提交时曾复现 BLOCKED。领先区间的去重核验仍待设计，见[排查依据](../.agents/notes/lessons-learned/replay.md) |
| TODO-07 | 点赞重建超时可能残留未启用的投影版本。有效版本不受影响，过期版本清理与长时退出尾延迟待后续维护和测量 |

## 下一步

优先核对 TODO-06 的恢复条件和 TODO-05 的故障场景。按[开发计划](development-plan.md)测量热门房间广播、连接容量和 Redis 负载。性能候选见[审查报告](ai-coding.md#性能与可靠性)。
