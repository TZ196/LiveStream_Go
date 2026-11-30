# 后端超时边界与退出验证

日期：2026-11-30。基线：`43dcabc`；任务分支：`fix/backend-timeout-boundaries`。本轮按 Redis、锁等待、Producer、HTTP/WebSocket、进程退出五个阶段实施，没有升级依赖、修改数据库结构、Topic、分区算法或事件格式。

原工作区的三处未提交修改保持原样；本轮在独立 worktree 开发。基线提交已经包含密码并发配置和职责注释，任务分支继承它，没有绕过此前工作。实施交付时尚未合并 `main`，随后用户授权合并；合并状态以 Git 记录为准。未删除任何分支。

## 修改结论

修复的是已有期限未覆盖的实际等待：Redis 网络与池等待、榜单和房间准入等待、Kafka 调用方等待、HTTP 实际响应写出、WebSocket 从准入到首屏、API/Worker 整体退出。

保留业务请求 Context、GORM `WithContext`、既有 `roomMutex.LockContext`、Producer 幂等发送、消费成功后提交位移、去重、投影核验与重建、慢连接断开、Ping/Pong 和连接归属租约。请求失败不等于业务一定未执行，不能因此生成新的事件编号。

### 调用链与预算

```text
HTTP → 3s 业务 Context → Service → Redis / GORM
     → Handler 返回 → 实际 Socket 写出（最多再 1s，总计不超过入口后 4s）

WebSocket 准入 → Upgrade → 归属确认 → 首屏查询 → 首屏写出
                  共用默认 6s 接入预算
首屏成功 → 独立连接生命周期 → 原心跳、读写期限、30s 租约

互动请求 → 有界 TryProduce → 等待回调或请求到期
                         → 底层记录由 SDK 和在途计数继续跟踪
暂停 → 等待发布调用返回 → Drain → 核验/重建 → Resume

Worker → 单条记录 10s → MySQL 事务成功 → Kafka 提交
停止信号 → 每进程一个 Shutdown Deadline → 等待真实完成 → 释放依赖
```

HTTP 的读请求期限仍为 5s；空闲 Keep-Alive 显式限制为 5s。响应期限不包含此前读取请求的时间，也不能强制打断 Argon2 等不支持取消的计算。Worker 指标端口读取期限为 3s。

### 关键取舍

- **Redis**：统一构造两种已有用途的客户端，不建立新的配置平台。业务客户端显式保留当前驱动默认值：连接 5s、读写各 3s、池等待 4s、最多 3 次重试、8–512ms 退避。归属客户端保留连接/读/写各 600ms、池等待 1.6s、关闭命令自动重试的策略，由连接编号核对未知结果。全部开启 `ContextTimeoutEnabled`，重试沿用原 Context。
- **锁**：短互斥锁只保护内存状态。复用既有容量为一的可取消令牌，约束房间变更和每场榜单刷新；外部 I/O 在数据锁外执行。安装榜单快照时核对投影版本，不能把旧版本结果写进新版本缓存。取消一次查询不会直接触发全局点赞恢复。
- **Producer**：使用驱动非阻塞入队和回调，不为每个请求创建发送协程。每个业务最多 10000 条、16 MiB 消息字节在途；这不等于进程 RSS 上限或实测容量。调用返回超时后，记录直到真实回调结束才归还名额。沿用原 `request_id/event_id`，不关闭 Producer 来中止单次调用。
- **Drain**：成功表示没有未结束的发送和回调，不表示每条记录都发送成功。各请求是否接受仍看 Broker 确认。所有重新开放点赞的路径都先排空；排空失败保持暂停。
- **WebSocket**：新增 `LIVESTREAM_WS_JOIN_TIMEOUT`，默认 6s，合法范围为大于零且不超过 7s，为前端原有 8s 首屏等待留余量。Upgrade 最多使用剩余预算中的 3s，首屏实际写出也取剩余预算。首屏成功后解除接入 Context，不限制长连接只能存活六秒。
- **退出**：API 与 Worker 各用一个默认 30s 总期限，读取原 `LIVESTREAM_SHUTDOWN_TIMEOUT`。先停止准入，再等待依赖使用者结束，最后释放客户端和数据库。`WaitGroup.Wait` 的观察超时不冒充完成；未完成时记录组件、剩余数量和已完成步骤，以非零状态退出，保留仍被使用的依赖供进程回收。

## 逐文件说明

下列路径以仓库根目录为基准。纯文档同步列在表后。

| 文件 | 修改前的缺口 | 修改后的实现与原因 |
| --- | --- | --- |
| `backend/internal/database/redis.go`（新增） | 构造分散，业务客户端没有启用 Context 网络期限 | 集中显式配置业务、连接归属两种策略，避免漏改客户端 |
| `backend/cmd/api/main.go` | 归属配置独立；Spin 及后续清理没有共用总期限 | 复用 Redis 构造；Run/Shutdown 按依赖顺序协调；全部完成后才关闭共享池 |
| `backend/cmd/api/likes.go` | Redis 默认构造；暂停无期限；普通重新检查可能绕过 Drain；退出无总预算 | 有限暂停；所有恢复路径先排空；背景任务计数及 Consumer 交还；共享退出 Context |
| `backend/cmd/api/danmaku.go` | Redis 默认构造；后台与回填直接无限等待关闭 | 复用构造；跟踪背景任务，顺序关闭消费组、回填器、Producer 和 Redis |
| `backend/cmd/backfill-like-board/main.go` | 维护命令仍使用默认 Redis Context 行为 | 使用与业务相同的构造，原维护流程不变 |
| `backend/internal/realtime/admission.go`（新增） | 共享读写锁覆盖外部等待，等待者不能取消 | 短锁登记在途数量、状态通知和既有令牌构成可取消业务屏障 |
| `backend/internal/realtime/likes.go` | 发布持准入读锁；暂停等待无 Context | 发布仅登记在途；暂停有限等待；请求使用 Manager 生命周期；停机后不能恢复准入 |
| `backend/internal/realtime/likes_leaderboard.go` | 榜单缓存锁内执行 Redis 和昵称查询 | 可取消刷新令牌、锁外查询、版本核对安装；请求取消和真实投影故障分开处理 |
| `backend/internal/httpserver/room.go` | 房间变更获取准入锁不接受请求期限 | 传递 HTTP Context；取消映射原有可重试依赖错误 |
| `backend/internal/realtime/capabilities.go` | 首屏榜单失败一律关闭点赞能力 | 在 Context 释放前分类错误，避免本地超时误伤全局状态 |
| `backend/internal/likes/kafka_producer.go` | ProduceSync 不能作为严格调用返回期限；无应用层在途边界 | TryProduce、有限等待、双重容量限制、回调记账；Drain/Resume 约束及有限关闭观察 |
| `backend/internal/danmaku/kafka_producer.go` | 与点赞相同的生产等待缺口 | 独立使用相同的小规模实现，保留各业务 Topic 和 Producer，不引入跨业务耦合 |
| `backend/internal/danmaku/service.go` | 请求结束后追加独立缓存回写、释放预算 | 只用父请求剩余时间；不足时保留原冻结事件，由既有执行租期和结果核对处理 |
| `backend/internal/httpserver/response.go` | Handler Context 不覆盖实际 Socket Flush；停机无业务入口检查 | 设置真实连接写期限；停止状态返回原有可重试错误 |
| `backend/internal/httpserver/server.go` | 标准网络没有实际响应写出保护；空闲期限使用框架默认值 | 安装响应期限中间件，显式设置 5s IdleTimeout |
| `backend/internal/config/config.go` | 没有接入整体预算；Worker 无同配置退出预算读取入口 | 增加 WS 接入时长和校验；Worker 复用退出环境变量，不要求 API 的 JWT 配置 |
| `backend/configs/.env.example` | 没有接入预算示例 | 增加默认 6s 的环境变量及适用范围说明 |
| `backend/internal/realtime/manager.go` | 接入多个子操作可累计超时；Close 直接无限 Wait | 单个接入预算覆盖首屏写出；停机与最终激活互斥；一次真实关闭信号和有限观察 |
| `backend/internal/realtime/delivery.go` | 首屏只受一般 5s 写期限约束，关闭通知另开 200ms | 首屏使用接入、租约、一般写期限的最小值并回传实际结果；关闭通知取剩余接入或退出预算，超期直接关 Socket |
| `backend/internal/realtime/ownership.go` | 条件清理重新创建独立 Context | 接受调用方剩余预算；超时由原 TTL 回收，仍校验原连接身份 |
| `backend/internal/realtime/presence.go` | 握手名额预留等待不可取消；无法配置总接入时长 | 准入接受 Context；组装阶段设置接入时长；原替换、人数、配额语义保留 |
| `backend/internal/realtime/metrics.go` | 抓取没有处理期限和共享并发限额 | 监听前依赖组装完成，首次抓取固定 Handler；一秒处理期限、最多两次在途抓取 |
| `backend/internal/likes/kafka_consumer.go` | 初始化失败、离组和关闭可无期限等待 | CloseContext 观察一次实际关闭；重放核验客户端沿用核验预算；Run 的处理/提交顺序不变 |
| `backend/internal/likes/kafka_group.go` | 组清理没有共享截止时间 | 组内成员共用同一个 Context，失败保留错误 |
| `backend/internal/likes/recovery.go` | 元数据客户端、临时投影失败清理重新取得独立预算 | 沿用核验/重建剩余预算；取消后保留未启用版本，不影响有效计数 |
| `backend/internal/danmaku/kafka_consumer.go` | 初始化失败、组成员关闭没有统一预算 | 与点赞一致的有限关闭观察，保留处理、隔离、成功后提交规则 |
| `backend/internal/danmaku/recent_recovery.go` | 回填 Wait 无观察期限；失败清理和元数据关闭独立计时 | 停止新任务后一次观察真实完成；清理沿用任务预算，取消后由 TTL 回收临时缓存 |
| `backend/cmd/worker/main.go` | Wait 与 Consumer 关闭无整体期限；defer 可能过早关闭数据库 | 共享退出预算，等当前事务和任务结束，关闭消费组后释放数据库；超时明确异常退出 |
| `backend/cmd/worker/metrics.go` | 指标实际写出未验证，退出另开五秒 | 使用实际写期限与并发限制，关闭继承 Worker 剩余预算 |

同步文档：`docs/design/{api-spec,architecture,kafka-events,reliability,websocket-protocol}.md` 维护各自契约；`docs/verification/plan.md` 增加 TIMEOUT-01～05；`docs/status.md` 和 `docs/README.md` 链接本报告。没有改动原工作区正在编辑的项目面试文档。

## 验证环境与复现

环境：WSL Linux/amd64，Go 1.26.8，启用 CGO；i7-13620H，运行时可用 16 个逻辑处理器。依赖保持 Hertz 0.10.6、Gorilla 1.5.3、go-redis 9.12.1、franz-go 1.20.4、GORM 1.31.2、MySQL 适配器 1.6.0、MySQL 驱动 1.10.2。

隔离中间件：MySQL 8.4.13（23306）、Redis 7.4.7（16379）、Kafka 4.0.0（19092，单 Broker）；只在临时库执行现有 V1～V9。Broker 暂停注入只操作 `ls-timeouts-kafka-20261130`。原开发库没有迁移、清空或回退位移；本轮核实原开发库仍为 V8。

测试文件按既有约定只保留本地，被 Git 忽略，不提交到任务分支或 main。新检出仅运行 `go test` 不会拥有本轮这些用例；需要本地夹具、隔离中间件和权限为 0600 的私有测试配置才能复现集成验证。测试配置不在 Git 中，测试日志不输出密码、JWT 或票据。全包测试前单独执行本地 `TestCreateTimeoutKafkaFixture` 准备固定业务外键；真实进程用例使用全新隔离中间件，不混用提交故障用例留下的数据库检查点。

在本 worktree 的 `backend/` 执行：

```bash
go vet ./...
go test ./...
go test -race ./...
go build ./...

# 默认套件主动跳过以下较慢或会启动进程的用例，分别显式执行。
LIVESTREAM_TEST_SLOW=1 go test -race ./internal/realtime -run '^TestWebSocketMissingPong$' -count=1 -v
LIVESTREAM_TEST_SLOW=1 go test -race ./internal/likes -run '^TestConsumerCommitTimeoutPreservesReplay$' -count=1 -v
LIVESTREAM_TEST_PROCESSES=1 go test -race ./cmd/api -run '^TestProcess' -count=1 -v
go test ./internal/database -run '^$' -bench '^BenchmarkRedisContextDeadline$' -benchtime=3000x -count=5 -benchmem
```

| 场景 | 预期 | 本轮实际结果 |
| --- | --- | --- |
| Redis 正常、不可达、池耗尽、重试到期、恢复 | 请求按原预算退出；恢复后可用 | 通过。50ms 预算与 200ms 响应延迟对照，包含后续恢复检查约 52.5ms；其他场景均有实测耗时断言 |
| Redis 正常请求微基准 | 检查正常请求的分配与耗时变化 | 三组各 300 次：原配置约 0.160～0.176ms/次，新配置约 0.171～0.264ms/次。由于出现慢样本，追加五组各 3000 次：原配置约 0.159～0.201ms/次，新配置约 0.149～0.182ms/次，均为 584B、15 次分配。未观察到稳定劣化，但仅为模拟服务样本，不证明没有开销或容量提升 |
| 锁等待取消、释放后可重入、并发场次变更 | 等待可取消，不重复释放，不破坏互斥 | 通过；包含 16 个协程各 50 次变更与读取竞争 |
| 榜单刷新竞争、并发查询 | 等待响应取消，快照版本一致，本地取消不暂停全局点赞 | 通过；真实 Redis 和 MySQL，24 个并发空榜读取 |
| 两种 Producer 确认迟到、不可达、关闭有在途记录 | 请求有限返回，真实记录继续记账，关闭不伪造完成 | 通过；延迟 SDK 回调交接验证 50ms 调用等待边界，两业务分别覆盖 |
| Drain 超时、失败后 Resume、恢复时发布 | 未排空不能恢复或接受新发送，排空后可重试原事件 | 通过；30ms 排空失败后拒绝恢复，解除延迟后排空成功、原事件重试成功 |
| MySQL 真实行锁竞争 | 50ms 事务到期不推进检查点，之后重放仅一条明细 | 通过；提交位置仍为原值，同事件重放没有增加明细数 |
| 数据已落库，Broker 暂停导致提交确认超时 | 不把 SQL 成功误认为撤销；消费返回失败，之后可安全重放 | 通过；本次提交等待 9.985s 后返回截止时间错误，重放后仍一行。驱动也可能返回 Broker 失效错误，不要求错误类型只能是 DeadlineExceeded |
| Hertz 慢读响应、Keep-Alive 后再请求 | 实际写出受限；下次请求重设期限 | 通过；16MiB 响应被截断并返回读取错误，正常空闲后复用连接请求成功 |
| 进房准入、首屏查询、首屏写阻塞 | 同一接入预算生效，名额和人数只清理一次 | 通过；80ms 等待/查询、50ms 首屏写期限分别注入；失败没有误删旧连接 |
| 进房后继续观看、替换后旧窗口重连 | 接入期限不关闭正常长连接，旧 watch 不能抢回 | 通过；150ms 接入预算下连接在 200ms 后仍可用，旧观看编号被拒绝 |
| 实际 Ping/Pong 失联 | 保留原 60s 读期限，租约续期不掩盖失联 | 通过；不回复 Pong 的连接约 60.39s 被回收 |
| Manager / 回填任务超过退出观察预算 | 返回超时但不伪造真实完成信号或释放任务名额 | 通过；释放被阻塞任务后，真实完成信号才关闭 |
| 真实 API、Worker、登录、房间、WebSocket、点赞和弹幕 | 原 ID 重试不重复落库；有活跃连接也能正常退出 | 通过；同一 3 赞请求两次、同一弹幕两次，SQL 最终为 3 赞/1 条；最终关闭通知补丁下，10s 退出预算中 API 约 4.65s、Worker 约 35.53ms 正常退出 |
| 真实进程退出预算不足 | 非零退出，报告未完成步骤，不提前释放共享池 | 通过；100µs 人为预算、8 个在途密码计算请求，最终约 7.33ms 后异常退出并记录 `shutdown_incomplete`。不是微秒级硬实时保证 |

Producer 延迟回调用例是驱动处理路径注入，不冒充实际网络延迟。消费提交故障另用真实 Broker 暂停验证；最初用同步 Hook 阻塞提交的夹具不能代表可取消网络等待，已经替换，没有据此修改消费提交语义。

HTTP 夹具最终先通过真实健康请求确认协议可用，再读取 200 响应头、暂停正文读取以触发写期限；合法的 EOF 或 TCP reset 均表示连接已关闭，不能把仅 TCP 可连接当作服务已经能正确响应。

原始证据保留在本机 `/tmp/ls-timeouts-final-{vet,test,race,build,benchmark}.log`、`/tmp/ls-timeouts-final-benchmark-stability.log`、`/tmp/ls-timeouts-consumer-network.log`、`/tmp/ls-timeouts-process-tests.log` 和 `/tmp/livestream-timeout-validation-20261130/`。默认全包检查、慢用例和真实进程用例分别记录，不能把默认跳过写成已执行。

前端和 Compose 配置未修改，对应检查不适用。未执行公网、跨 API、生产容灾、长时高负载及大规模慢连接验证，不提供容量或性能提升指标。

## 剩余边界与独立问题

1. **Context 是协作取消。** Argon2 运算不能中途取消，仍由现有密码计算并发限制控制资源；计算结束后检查取消。SDK Close、WaitGroup 的等待观察可以超时，但不声称它们的内部协程已经结束。
2. **未知结果沿用原身份。** 调用到期可能已经写入 Kafka。客户端保持原请求号、事件号和场次，消费用原业务幂等键；弹幕冻结记录的 15s 执行租期和查询仍是已有边界。没有新增 Outbox，也不保证端到端 Exactly Once 或离线观众必达。
3. **过期后的清理是尽力完成。** 接入、弹幕和最近缓存不追加独立清理预算；租约、回填临时键依靠原 TTL。点赞重建期限耗尽时可能保留未启用随机版本的 Redis 键和 SQL 投影记录，需要后续维护；它们不能作为有效投影启用。本轮不增加后台清理平台。
4. **异常退出仍可能留下真实工作。** 总预算耗尽时报告在途连接、准入、发布或背景任务数量，进程非零退出，不调用会与这些工作竞争的共享池关闭。已成功提交的 SQL/Redis 结果按现有规则核对和重放。
5. **发现原有弹幕首次提交边界。** `internal/danmaku/requests.go` 的 `ValidateRealtime` 在分区 Redis 处理进度大于零、Kafka 尚无首次提交位置（-1）时进入 `BLOCKED`。隔离进程强制结束后复现了这一正常重复消费窗口。该规则本轮未改动，不能宣称弹幕任意强杀后都自动恢复；应另行设计领先区间去重依据的核验，禁止直接清除进度或跳过消息。
6. **没有证明容量上限。** Producer 条数/字节是保护阈值；热门房间广播、DB 连接池饱和、内存、退出尾延迟仍需更长负载测试。原开发库 V8 与代码要求 V9 的差异要在启动原服务前按部署说明处理。

在已执行的并发与业务样本中没有发现重复落库、重复计数、重复人数清理或竞态告警；这不能替代长期负载和所有故障组合的验证。

## 面试回答：本轮最值得讲的八问

**1. 你具体修复了什么，而不是给所有函数加一个 Timeout？**

我沿调用链检查期限是否真正落到等待点。已有 HTTP 三秒 Context 和房间可取消锁保留，补齐了 Redis 网络期限、锁等待、Producer 调用等待、首屏写出和整体退出。关键是让业务预算约束实际操作，而不是只在上层返回一个超时错误。

**2. Redis 方法已经传 Context，为什么还要改配置？**

Context 是取消信号和业务截止时间，Socket Deadline 是网络读写退出条件。当前 go-redis 版本默认没有开启 `ContextTimeoutEnabled`，传入 Context 不代表网络读写一定取它的截止时间。我统一客户端构造并保留有限重试、池等待和网络超时，用 50ms 预算和 200ms 延迟的模拟服务验证，而不是只检查配置值。

**3. 如何让锁等待响应取消，又不破坏榜单一致性？**

我复用原来的容量为一令牌，等待时同时选择令牌和 `ctx.Done()`。榜单数据锁只复制和安装快照，Redis/MySQL 查询在锁外；每场刷新令牌约束同场刷新，安装前核对投影版本。已经取得的令牌必须归还，未取得不能 Unlock，取消单个查询也不能误判整个点赞投影损坏。

**4. Kafka 设置五秒投递超时，为什么还需要改发送等待？**

驱动的投递期限与业务函数严格返回期限不同，尤其在幂等发送中。我使用 TryProduce 和容量为一的回调结果通道，调用者到期可以返回，SDK 继续跟踪未完成消息。记录数和字节有上限，不为每次请求新增发送协程；调用方超时也不提前释放真实在途名额。

**5. 超时后直接重发为什么危险？Drain 又解决什么？**

超时只说明没有及时拿到结果，Kafka 可能已经收到。重试必须保持原事件身份，由 Redis 和数据库的业务幂等防止重复处理。暂停先禁止新发送，再 Drain 等真实在途结束后取得恢复边界；Drain 失败保持暂停。排空不是所有事件发送成功的证明，接受确认仍依赖对应 Broker ACK。

**6. 数据库已提交，Kafka Offset 提交超时怎么办？**

不能把已提交的事务当作回滚，也不能跨过失败记录继续提交后面的位移。消费者返回失败，重启后可能重放同一事件，原 Inbox/唯一键让明细和计数保持幂等。我暂停真实 Broker 做过验证，提交约十秒失败后，同事件重放在数据库仍只有一行。

**7. WebSocket 加六秒超时，会不会看六秒就断开？**

六秒只覆盖准入、Upgrade、归属登记和首屏实际写出，子操作共享剩余时间。首屏成功后解除接入 Context，业务使用 Manager 的连接生命周期，继续沿用原 20s Ping、60s 读期限、5s 写期限和 30s 租约。接入失败与长连接断开都走幂等清理，避免人数多扣或旧连接误删新归属。

**8. 退出超时后，是不是所有 Goroutine 都被停掉了？**

不是。API 和 Worker 分别只创建一个退出总预算，各组件消耗剩余时间；完成信号只在真实工作结束后关闭。预算不足时明确报告残留组件，以非零状态退出，并保留仍被工作使用的共享池，不能超时后先关闭数据库再让事务继续运行。这是可观察、有限等待的退出流程，不是 Go 的强制协程终止能力。
