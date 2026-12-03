# 从源码理解后端

这份导航帮助你从一次用户操作走到代码实现。它描述当前代码的位置和调用顺序；协议细节只在 [docs 设计文档](../docs/README.md) 中维护。当前是一个 Go Module、一个 API 进程和一个 Worker 进程；不是多实例部署。

## 先认识入口和分层

1. [cmd/api/main.go](cmd/api/main.go)：加载配置，创建数据库、服务和共享连接管理器，启动 HTTP 服务，并安排退出。
2. [internal/httpserver/server.go](internal/httpserver/server.go)：创建 Hertz，注册路由和中间件。Handler 校验输入、调用业务并映射响应。
3. `internal/*/service.go`：定义业务规则。Repository 负责 GORM 查询和事务，不把 Hertz 请求上下文传入业务层。
4. Worker 入口组装资源、并行启动两个启用的任务，收到停止信号后等待并关闭。追踪一条记录的事务、重试或阻断，从对应业务文件进入。[Worker 入口](cmd/worker/main.go) · [点赞持久化循环](cmd/worker/likes.go) · [弹幕持久化循环](cmd/worker/danmaku.go)
5. [cmd/migrate/main.go](cmd/migrate/main.go) 与 [migrations/migrate.go](migrations/migrate.go)：独立执行版本迁移；API/Worker 启动只检查结构，不自动迁移。

实际所需数据库版本由 [database/mysql.go](internal/database/mysql.go) 的 `RequiredSchemaVersion` 决定；当前为 V9。执行迁移前先读 [迁移边界](../docs/design/database.md#迁移与版本)，不要把编写迁移等同于授权执行生产迁移。

## 账号与房间

注册入口是 [httpserver/auth.go](internal/httpserver/auth.go) 的 `register`，再到 [user/service.go](internal/user/service.go) 校验用户名和密码，[user/password.go](internal/user/password.go) 哈希密码，最后由 [user/repository.go](internal/user/repository.go) 写 MySQL。登录验证成功后由 [user/token.go](internal/user/token.go) 签发 JWT；后续身份由认证中间件解析。

房间入口在 [httpserver/room.go](internal/httpserver/room.go)。[room/service.go](internal/room/service.go) 处理权限与状态，[room/repository.go](internal/room/repository.go) 负责事务：创建房间时建立首个场次，重新开播时建立新场次。为什么要区分长期房间与单次场次，见 [领域模型](../docs/design/domain-model.md#房间状态)。

## 连接：先取得票据，再升级 WebSocket

浏览器持 Bearer 换取一次性房间票据。Hertz 将 `/ws/rooms/:id` 交给 `ServeHTTP`。它核销票据、占用连接名额，升级后复查场次并取得 Redis 归属。登记成功后，`runConnection` 等首帧写出，再开始读消息。[HTTP 票据路由](internal/httpserver/realtime.go) · [票据](internal/realtime/ticket.go) · [握手](internal/realtime/handshake.go) · [连接生命周期](internal/realtime/connection.go)

按账号查当前窗口和实际连接名额，看 `presenceState`。按场次查观众和待广播状态，看 `audience`。每个 `connection` 持有自己的有界发送队列、关闭信号和租期，写循环独占该 Socket 的业务写入。[成员登记与人数](internal/realtime/presence.go) · [场次目录](internal/realtime/audience.go) · [Redis 归属](internal/realtime/ownership.go) · [消息投递](internal/realtime/delivery.go)

## 点赞：一条请求，两个独立消费组

```text
浏览器批量点击 → WS LIKE → Kafka live.events
                         ├─ live-realtime → Redis 投影 → 本机连接推送
                         └─ live-persistence → MySQL 事务
```

1. 浏览器聚合 500 毫秒内的点击并保留待确认批次。WS 接入解帧，构造稳定的事件编号，然后登记一次在途发布。[客户端](../frontend/src/likes.ts) · [点赞接入](internal/realtime/likes.go) · [事件身份](internal/likes/event.go)
2. `likes.Service.Submit` 核对房间当前场次，交给启动时创建的同一个 Producer。Broker 确认后，WS 接入层才向客户端入队 ACK。恢复期间先关闭准入、等待已准入调用和 Producer 真实发送排空，再启用已核对的投影。[点赞提交](internal/likes/service.go) · [Producer](internal/likes/kafka_producer.go) · [发布准入](internal/realtime/admission.go)
3. API 的 `distribution.Likes.deliver` 先确保场次投影就绪，再原子去重计数并同步本场待推送状态。随后本机连接收到总数、个人数或榜单更新。[实时消费](internal/distribution/likes.go) · [Redis 投影](internal/likes/projection.go) · [计数脚本](internal/likes/lua/project_like.lua) · [计数推送](internal/realtime/likes_updates.go) · [榜单](internal/realtime/likes_leaderboard.go)
4. Worker 独立消费同一事件，在一笔事务中写 `consumer_inbox`、点赞明细和检查点，成功后提交本组 Kafka 位移。[Worker 点赞入口](cmd/worker/likes.go) · [持久化事务](internal/likes/persistence.go)

需要理解重复消息、结果未知或 Redis 重建时，再读 [可靠性设计](../docs/design/reliability.md)。

## 弹幕：审核后发布，三条独立消费路径

```text
浏览器 WS DANMAKU → 登记/限流 → AC 审核 → Kafka live.danmaku
                                           ├─ danmaku-realtime → 场次分发 → 本机连接
                                           ├─ danmaku-persistence → MySQL
                                           └─ danmaku-recent-cache → Redis 最近缓存
```

1. [realtime/danmaku.go](internal/realtime/danmaku.go) 接收消息，[danmaku/service.go](internal/danmaku/service.go) 按顺序核对原请求、登记限流、审核、冻结事件并发布。审核器由 [danmaku/moderation.go](internal/danmaku/moderation.go) 在启动时加载 [词库](configs/moderation_words.tsv)；命中时不发布 Kafka。
2. API 启动三个独立任务。健康检查决定能否提交新弹幕。实时组把记录加入本场有界队列、向观众分发后登记处理进度。最近缓存组独立更新 Redis，供最近列表查询。[启动与健康检查](cmd/api/danmaku.go) · [观众实时消费](internal/distribution/danmaku.go) · [场次投递](internal/realtime/danmaku_delivery.go) · [最近缓存消费](internal/danmaku/recent_consumer.go)
3. Worker 的弹幕组在同一事务中写弹幕和检查点，通过业务表唯一键去重。永久异常交给本组隔离事务。[Worker 弹幕入口](cmd/worker/danmaku.go) · [弹幕事务](internal/danmaku/persistence.go) · [异常隔离](internal/danmaku/failed_events.go)
4. [httpserver/danmaku.go](internal/httpserver/danmaku.go) 暴露最近缓存与既有 MySQL 历史接口。[frontend/src/danmaku.ts](../frontend/src/danmaku.ts) 在连接后请求最近缓存；[RoomDanmaku.vue](../frontend/src/components/RoomDanmaku.vue) 处理展示和上拉分页。缓存缺失时 [recent_recovery.go](internal/danmaku/recent_recovery.go) 等待持久化屏障，再从现有 MySQL 弹幕表重建；恢复刚完成时屏障后的消费仍可能有延迟。

V2 事件冻结服务端接收时间，供最近缓存及重建使用；V1 仍可读取，但没有可靠的服务端时间，不进入 V2 最近缓存。详细时间、分页及故障边界见 [可靠性设计](../docs/design/reliability.md#最近弹幕旁路缓存)。

## 遇到故障时从哪里看

- 发布结果未知：看 [danmaku/service.go](internal/danmaku/service.go) 的 `Submit` 和 [可靠性设计](../docs/design/reliability.md#弹幕登记审核与结果核对)；重试不能随意更换请求 ID。
- 点赞 Redis 丢失：看 [likes/recovery.go](internal/likes/recovery.go)，它在检查依据和 Worker 进度后重建投影；不是简单清零继续消费。
- Kafka 或 MySQL 故障：看 [likes/kafka_consumer.go](internal/likes/kafka_consumer.go)、[danmaku/kafka_consumer.go](internal/danmaku/kafka_consumer.go) 和两条持久化路径。业务事务或可靠隔离成功后才推进相应组位移。
- 运行与验证：从 [运行说明](../docs/deployment.md) 和 [项目状态](../docs/status.md) 找实际命令与历史报告。`*_test.go` 与 `frontend/tests/` 按当前仓库规则仅保留本地；新检出的 `go test` 若显示 `no test files`，不代表执行了用例。
