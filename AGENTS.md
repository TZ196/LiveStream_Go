# LiveStream 项目工程规则

适用于整个仓库。先执行 `git status --short --branch`，保护已有修改。进入模块前读沿途存在的 `AGENTS.md`、相关设计、实现和本地测试。已有授权持续有效，既不重复确认也不扩大范围。

## 项目与入口

面向本地开发的直播互动系统。用户登录、管理房间，按开播场次收发弹幕、点赞和查看在线人数。保持单 Go Module 的模块化单体、单 API 和独立 Worker。未经授权不拆微服务，不换框架，不引入 Kubernetes、Istio、Envoy、支付或音视频推流。

| 路径 | 职责与基线 |
| --- | --- |
| [backend/go.mod](backend/go.mod) 与 go.sum | Go 1.26.8、Hertz 0.10.6、Gorilla WebSocket 1.5.3、GORM 1.31.2 / MySQL 驱动 1.6.0、go-redis 9.12.1、franz-go 1.20.4 |
| [backend/cmd](backend/cmd) | api 组装 HTTP、实时连接与观众消费，worker 组装持久化消费。migrate 与 backfill-like-board 为独立运维命令 |
| [backend/internal](backend/internal) | httpserver 与 realtime 接入，user、room、likes、danmaku 管业务，distribution 将消费结果交给实时连接。config、logging、database 提供基础能力 |
| [backend/migrations](backend/migrations) 与 [configs](backend/configs) | 版本迁移、配置样例、审核词库。禁止改写成功迁移或提交本地配置 |
| [frontend/src](frontend/src) | Vue 3.5.45 Composition API、TypeScript 5.9.3、Vite 8.3.8。按 [package.json](frontend/package.json) 使用 Node ≥22.12.0、npm 11.20.0，保持锁文件一致 |
| [Compose](deployments/docker/compose.yaml) | MySQL 8.4.13、Redis 7.4.7、Kafka 4.0.0 单 Broker 和 Topic 初始化。当前应用在宿主运行，开发环境以 WSL2 Ubuntu 为目标 |

版本随锁定文件核对。运行见[部署说明](docs/deployment.md)，链路见[后端导航](backend/ARCHITECTURE.md)，事实与缺口见[状态](docs/status.md)。不要把阶段目标、配置上限或历史报告当成本次实现或实测容量。

## 任务流程

1. 简单任务在授权内直接做，仍须验证。复杂、跨模块或并发任务先说明需求、验收、技术方案、影响、失败恢复和验证方式。发现架构冲突先报告。
2. 核心架构、公共接口或协议、数据库结构、主要依赖更换和功能删除须有具体人工授权。缺少授权时先给方案，等待确认再做相应部分。其余工作继续。
3. 拆分任务，按场景选 [Skills](.agents/skills)，只读相关资料。先复用原实现，限制改动范围，不顺手重构或升级。不得擅自安装全局工具、改机器配置、迁移目录或动用户文档和 Word 临时文件。
4. 实现后执行适用检查，再从差异和原始证据独立审查，修复并复验。需要独立评审者时如实记录是否完成。给出验收材料，人工在合并前验收。按下方持续授权交付，必要时同步 Skills 和 Notes。
5. [设计索引](docs/README.md#设计索引)中的需求、领域与各专文是契约来源。变更同步相关设计和[验收](docs/verification/plan.md)，详细证据放在 [reports](docs/verification/reports)，状态页只留当前摘要、问题、下一步和入口。按[开发计划](docs/development-plan.md)查相关 REF/ISSUE，记录取舍和证据，不照搬参考项目或依赖其副本。
6. [Notes](.agents/notes)只记跨模块导航、可查证的长期决策和经验。变更时标明取代关系，避免复制契约。按重复需求维护技能，缺少非必要模板或工具不阻塞工作。规则文件本身无法强制执行权限或分支保护。

## 实现边界

- `main.go` 只管配置、组装、启停。Handler 校验和映射响应，Service 管业务，Repository 管 GORM 查询与事务。新增功能先找所属业务包，确有独立职责才建包，在入口注入依赖。禁止把 Hertz 请求对象传到业务或存储层。鉴权、限流、错误映射用 Hertz 兼容实现。
- Go 按职责拆文件与结构体。变量名体现业务含义，展开难读的链式表达式，优先直白流程。中文注释说明边界、失败原因和必要回调的触发时机。显式处理错误，保留上下文与可判定原因。
- 配置在 `internal/config` 解析校验。业务日志沿用 slog 结构化字段。源码、样例、日志、测试和 Git 不含真实密码、令牌、票据、私钥。浏览器侧不放服务端密钥。
- 传递 `context.Context` 和超时。每个 goroutine 有退出和回收路径。明确共享状态的锁、Channel 关闭方、队列上限和满载处理。关闭时停止准入，在预算内排空并释放连接池与后台资源。
- MySQL 经 GORM 创建池并通过 `DB()` 配置和关闭。依据查询、唯一性及事务边界设计索引。结构变化只追加 Go Migration，独立命令按版本顺序成功记账、失败停止。API 和 Worker 不运行 AutoMigrate。交代兼容、数据影响和恢复方案。
- Vue 按业务拆页面与组件，复用 `src/api` 和 `src/realtime.ts`。保持 ID、错误、心跳、事件去重和重连语义一致，离房释放监听器、连接和计时器。

## 实时与一致性

- Bearer HTTP 换一次性房间票据，Gorilla 经 Hertz HTTP Adaptor 升级。核对身份、Origin、场次、消息大小及期限。每连接单读单写，慢客户端按有界队列策略关闭，清理幂等。
- RoomHub 职责由 realtime.Manager 等承担。Redis 租约保证账号归属，新窗口可替换旧连接。按场次统计本机有效账号，握手与退出连接也占配额。V1 不建 room_members。多实例和关房在途边界查[领域模型](docs/design/domain-model.md)。
- 点赞 `live.events` 按 `room_id:event_id`，弹幕 `live.danmaku` 按 `room_id:user_id`。仅保证分区日志顺序。改键或分区数先评估兼容。各组职责见 [Kafka 设计](docs/design/kafka-events.md)。
- 区分请求、事件、生产重试、消费重放与客户端去重。Broker 确认后才接受，不承诺已广播、落库、离线必达或端到端 Exactly Once。Worker 事务内完成幂等、业务结果与检查点，成功后才提交连续完成的分区位移。
- Redis 键按用途、归属与版本设计，明确数据结构、上限、过期和恢复依据。Lua 原子去重计数。按[可靠性设计](docs/design/reliability.md)处理原请求重试、未知结果、退避、隔离与恢复。禁止清空计数后从已提交位置续跑，或绕过恢复流程回退实时位移。

## 验证与交付

- 先确认工作目录、入口、测试和脚本。Go 改动先对改动文件 `gofmt`，在 `backend/` 执行 `go vet ./...`、`go test ./...` 和 `go build ./cmd/api ./cmd/migrate ./cmd/worker`。涉及其他命令另构建。并发变更在支持环境跑相关 `go test -race`。依赖变化核对 go.mod、go.sum、导入，`go mod verify` 仅查完整性。
- Go 用例在包内按 `Test行为_场景` 命名，前端按功能组织 `tests/*.test.cjs`。`*_test.go`、`frontend/tests/` 与测试产物只留本地，不提交推送。已跟踪测试仅移出索引、保留本地，不改历史。按 P1a 约定不恢复 config_test.go、server_test.go，不加替代文件或专用注入接口。
- 前端在 `frontend/` 执行 `npm run type-check`、`npm run build` 和已有相关测试 `npm test`。Compose 改动在根目录执行 `docker compose -f deployments/docker/compose.yaml config --quiet` 并按影响验证启动。配置通过不能证明服务已运行。
- 新功能覆盖正常、拒绝和边界。数据与消息变更在隔离环境验证故障、重试、重复消费和恢复。性能先测再改，附环境、负载、口径和复现命令。区分通过、失败、未运行和不适用。`no test files` 表示没有执行用例。禁止编造结果。
- 纯文档和规则检查内容、引用、差异。仓库根目录运行 `python3 .agents/check.py`，变更共享技能后先用 `python3 .agents/check.py --sync-claude` 更新入口。检查 `git diff --check`、工作区和暂存区实际差异。

## Git 与人工验收

- 每项任务从更新后的 `main` 建一个任务分支，保持主干稳定。同一任务沿用分支。只暂存已授权的相关改动，排除凭据、测试、构建产物和临时文件。提交沿用简短、说明行为的标题，如 `docs: 更新房间恢复验证`。
- **持续授权**。每轮修改并完成适用检查后必须提交并推送当前任务分支到同名 origin 分支，首次建立 upstream，无需再次确认。推送失败保留提交、排查并如实报告。任务完成后建面向 main 的 PR，写明范围、风险及实际验证。交付说明入口、改动、结果、剩余问题、提交、推送及 PR 实际状态。
- **逐次授权**。检查符合仓库要求后，仍须明确说明对象并获得本次同意才能合并及同步本地主干。删除任何本地或远程分支另需当次同意，合并授权不含删除。询问能否操作仅授权检查与回答。生产部署、破坏性数据操作、强推和覆盖稳定分支均需单独明确授权。开发迁移不授权在生产执行。
