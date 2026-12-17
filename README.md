# LiveStream 实时直播互动系统

面向学习和本地开发。房主可以创建、结束和重新开播同一个房间。每次开播有独立场次，观众登录后可以看在线人数、发弹幕、连续点赞和查看本场榜单。直播画面使用本地演示图，项目不提供音视频推流。

## 本地运行

按[运行说明](docs/deployment.md)准备配置与中间件，确认数据库版本和备份后执行独立迁移。当前代码要求 V9。API、Worker 和前端在宿主分别运行，Compose 负责 MySQL、Redis、Kafka 和 Topic 初始化。启用互动还需核对[点赞](docs/deployment.md#本地点赞链路启动powershell)和[弹幕](docs/deployment.md#启用弹幕与审核)开关。

| 运行目录 | 入口 | 用途 |
| --- | --- | --- |
| `backend/` | `go run ./cmd/api` | Hertz HTTP、WebSocket、实时消费与最近弹幕缓存 |
| `backend/` | `go run ./cmd/worker` | 批量持久化点赞和弹幕 |
| `frontend/` | `npm run dev` | Vue 3 直播间页面，默认 [127.0.0.1:5173](http://127.0.0.1:5173) |

依赖版本见 [Go Module](backend/go.mod)、[前端清单](frontend/package.json) 和 [Compose](deployments/docker/compose.yaml)。

## 一次互动经过哪里

| 操作 | 数据路径 |
| --- | --- |
| 注册登录、管理房间 | HTTP → 用户或房间服务 → GORM → MySQL。房间和开播场次由 `live_rooms`、`live_sessions` 分别维护 |
| 进入直播间 | Bearer 换一次性票据 → WebSocket 握手 → Redis 归属租约和本机成员管理。同账号换窗口时替换旧连接 |
| 点赞 | 浏览器合并点击 → 登记原请求及数量 → Kafka → API 更新 Redis 计数与前 100 名，Worker 独立写入 MySQL |
| 弹幕 | 请求登记与限流 → 词库审核与事件冻结 → Kafka → 实时广播、最近缓存和数据库持久化分别推进 |

收到接受确认表示 Broker 已确认发布。浏览器收包、Redis 展示和 MySQL 落库可能有时差。结果未知时沿用原请求号。最近弹幕按可信服务端接收时间展示五分钟窗口，缓存预热与历史查询的边界见[可靠性设计](docs/design/reliability.md)。

## 继续阅读

- [后端源码导航](backend/ARCHITECTURE.md)按调用链定位实现，[项目状态](docs/status.md)列出已知缺口与下一步。
- [文档导航](docs/README.md)汇总设计、验收方法和实际执行报告。
- [工程规则](AGENTS.md)说明任务、验证和 Git 流程。Codex 使用 `$performance-analysis`，Claude Code 使用 `/performance-analysis` 即可选用同一套性能分析流程。
