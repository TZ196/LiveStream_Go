# AI Coding 使用指南与工程审查

[工具使用](#双工具使用与验证) · [技能选择](#规则和文件清单) · [后续维护](#维护与自动化建议)

2026 年 12 月 17 日。基线 `b93ecb1`，对应 DOC-01。先核对目录、实现、设计、部署与本地验证条件，再整理规则和工作流。此次仅修改工程指导、检查脚本与文档。

## 项目审查

| 核查范围 | 代码事实和规则依据 |
| --- | --- |
| 依赖和进程 | [Go 1.26.8](../backend/go.mod) 使用 Hertz 0.10.6、Gorilla WebSocket 1.5.3、GORM 1.31.2、MySQL 适配器 1.6.0、go-redis 9.12.1、franz-go 1.20.4 与 Prometheus 客户端 1.25.0。[API](../backend/cmd/api/main.go) 和 [Worker](../backend/cmd/worker/main.go) 共享一个 Module，按配置独立启动 |
| HTTP 和数据 | [Hertz 路由](../backend/internal/httpserver/server.go)与中间件处理身份与响应。[用户服务](../backend/internal/user/service.go)做规范化和凭据校验，[密码模块](../backend/internal/user/password.go)使用 Argon2id。用户和房间由 GORM 仓储访问，房间变更用[事务](../backend/internal/room/repository.go)维护开播场次。只读历史有专用查询仓储 |
| 连接和并发 | [签票和升级](../backend/internal/httpserver/realtime.go)经 Hertz Adaptor 接入 Gorilla。票据在 API 内，归属租约在 Redis。[观众集合](../backend/internal/realtime/audience.go)和[连接写循环](../backend/internal/realtime/delivery.go)用锁、有界队列及退出信号协调。人数按有效账号，配额还包括握手和退出中的连接 |
| 点赞 | [提交](../backend/internal/likes/service.go)验证场次并绑定原请求数量，再发 `live.events`。实时组通过 [Lua](../backend/internal/likes/lua/project_like.lua)更新去重标记、计数、榜单和进度。[持久化组](../backend/internal/likes/persistence_batch.go)核对 inbox、明细和异常，事务后提交位移 |
| 弹幕 | [服务](../backend/internal/danmaku/service.go)执行登记、限流、AC 审核和事件冻结，再发 `live.danmaku`。API 中实时广播与[最近缓存](../backend/internal/danmaku/recent_consumer.go)各有消费组，Worker 另有[持久化组](../backend/internal/danmaku/persistence_batch.go)。缓存 ZSET 按场次保留最近五分钟、最多 300 条。两个 Topic 共五组 |
| 数据版本 | [独立迁移](../backend/migrations/migrate.go)同连接取锁、顺序执行并记录成功版本。[版本检查](../backend/internal/database/mysql.go)要求 V9。没有连接用户数据库推断实际版本 |
| 配置和错误 | [配置](../backend/internal/config)校验运行参数，[业务日志](../backend/internal/logging/logging.go)用 slog JSON，Hertz 保留原生日志格式。[响应映射](../backend/internal/httpserver/response.go)隔离底层错误。进程使用信号取消及有期限的关闭流程 |
| 前端 | [Vue 3.5.45、TypeScript 5.9.3、Vite 8.3.8](../frontend/package.json)，Node ≥22.12.0、npm 11.20.0。[房间页](../frontend/src/pages/RoomDetailPage.vue)已展示在线人数，交互共用[实时连接](../frontend/src/realtime.ts) |
| 部署与测试 | [Compose](../deployments/docker/compose.yaml)提供 MySQL 8.4.13、Redis 7.4.7、Kafka 4.0.0 单 Broker 和初始化任务。未见应用 Dockerfile、仓库 CI 或启用的项目 Hook。[忽略规则](../.gitignore)排除测试源码。本次未发现本地 Go 测试，前端有点赞和弹幕两份 `*.test.cjs`，另有未被 npm test 通配符选中的浏览器脚本 |

## 性能与可靠性

以下是排查顺序和可验证假设。此次没有压测，也没有改变业务行为。历史短测只能说明对应环境下曾经观察到的结果。

| 优先项 | 已有依据 | 下一步 |
| --- | --- | --- |
| 恢复正确性 | [TODO-06](status.md#待解决问题)已有复现。弹幕实时组无首次提交且 Redis 已有正进度时，可能触发[保护](../backend/internal/danmaku/requests.go) | 保留日志范围、组位置和进度，先设计领先区间核验，禁止直接跳过 |
| 热房间点赞 | [EnsureSession](../backend/internal/likes/initializer.go)在 READY 路径仍取得事务行锁并访问 Redis | 固定总速率比较单场与多场，分别记录锁等待、连接池等待、Redis 往返及实时组积压 |
| 活动场次查询 | [查询](../backend/internal/room/repository.go)按房间和未结束筛选，[唯一键](../backend/migrations/000004_create_sessions_likes.go)位于生成列 | 增加同房历史场次数，在隔离库比较执行计划、扫描行数和尾延迟，先验证索引实际使用情况 |
| 弹幕 Redis 成本 | [最近缓存写入](../backend/internal/danmaku/lua/recent_add.lua)逐项解码核对冲突。[请求登记](../backend/internal/danmaku/lua/begin_request.lua)使用共享账本和十万条保护上限 | 对比不同集合大小、消息长度和用户分布下的 Lua 耗时、拒绝率及内存。账本上限不能换算为实测吞吐 |
| 扇出与持久化 | [历史短测](verification/reports/soak-tool.md)和[批量报告](verification/reports/worker-batch-persistence.md)没有覆盖长期容量 | 分开测确认、入队、浏览器收包及落盘。同步观察断连、重连与每分区积压 |

完整缺口仍由[状态页](status.md)维护。多 API、协议和表结构变更、恢复策略调整涉及的架构与契约决策需按范围先获人工确认。

## 规则和文件清单

[AGENTS.md](../AGENTS.md)保留持续授权及安全边界，按任务读取。项目与入口对应依赖清单和两个进程。实现边界依据 HTTP、业务包、仓储和 Vue 调用关系。实时与一致性对应上述两条消息链路。验证与交付区分本地用例、编译和进程行为。任务流程与 Git 条款来自仓库已有授权，日常提交推送和 PR 可继续执行，合并、删分支、部署分别控制。

新增共享文件如下。每行两个链接分别指向完整流程和可生成的 Claude 入口，最后一列是该流程按需读取的主要参考。

| 技能文件与入口 | 触发场景 | 工作流程 | 参考 |
| --- | --- | --- | --- |
| [requirement-analysis](../.agents/skills/requirement-analysis/SKILL.md) · [Claude](../.claude/skills/requirement-analysis/SKILL.md) | 需求范围、角色与验收 | 拆正常和失败路径，明确可见结果 | 领域模型、验收计划 |
| [architecture-design](../.agents/skills/architecture-design/SKILL.md) · [Claude](../.claude/skills/architecture-design/SKILL.md) | 跨模块与依赖变更 | 追踪状态归属，比较替代方案、退出和恢复 | 进程导航、系统架构 |
| [go-development](../.agents/skills/go-development/SKILL.md) · [Claude](../.claude/skills/go-development/SKILL.md) | Go 服务和资源管理 | 沿调用者改动，查取消、锁、异常退出和构建 | 房间仓储、两个进程入口 |
| [frontend-development](../.agents/skills/frontend-development/SKILL.md) · [Claude](../.claude/skills/frontend-development/SKILL.md) | Vue 页面、重连、状态 | 核对会话，处理旧帧、重试和卸载，实测浏览器 | 直播间页面、实时封装 |
| [api-design](../.agents/skills/api-design/SKILL.md) · [Claude](../.claude/skills/api-design/SKILL.md) | HTTP 契约或错误码 | 查路由开关、身份、校验、响应与客户端 | HTTP 专文、三处路由 |
| [websocket-design](../.agents/skills/websocket-design/SKILL.md) · [Claude](../.claude/skills/websocket-design/SKILL.md) | 连接、接管、心跳和广播 | 核对票据、租约、单写与旧窗口清理 | 连接协议、双窗口报告 |
| [redis-design](../.agents/skills/redis-design/SKILL.md) · [Claude](../.claude/skills/redis-design/SKILL.md) | Lua、限流、投影和缓存 | 列键和丢失后果，检查重放、过期与恢复 | 数据设计、登记和投影脚本 |
| [database-design](../.agents/skills/database-design/SKILL.md) · [Claude](../.claude/skills/database-design/SKILL.md) | 慢查询、表约束、事务 | 对照真实 SQL、索引和执行计划，复核结果 | 当前场次查询、表迁移 |
| [database-migration](../.agents/skills/database-migration/SKILL.md) · [Claude](../.claude/skills/database-migration/SKILL.md) | 迁移与版本不匹配 | 先核对连续版本，评审兼容与停写，隔离验证 | 迁移器、V9 示例 |
| [kafka-event-processing](../.agents/skills/kafka-event-processing/SKILL.md) · [Claude](../.claude/skills/kafka-event-processing/SKILL.md) | 位移、分组、批量、重放 | 对照分区日志范围，核对检查点和异常裁决 | 事件设计、批量报告 |
| [testing](../.agents/skills/testing/SKILL.md) · [Claude](../.claude/skills/testing/SKILL.md) | 验证选型与证据 | 查现存用例，分范围执行，区分跳过和通过 | 验收计划、脚本清单 |
| [performance-analysis](../.agents/skills/performance-analysis/SKILL.md) · [Claude](../.claude/skills/performance-analysis/SKILL.md) | 性能排查和优化对比 | 定义终点，选择单变量对照并报告分位数 | 指标口径、热点代码 |
| [code-review](../.agents/skills/code-review/SKILL.md) · [Claude](../.claude/skills/code-review/SKILL.md) | 审查差异或 PR | 从验收条件找反例，核对原始结果和复验 | 契约索引、测试流程 |

另外新增以下七个文件。

| 文件 | 用途 |
| --- | --- |
| [CLAUDE.md](../CLAUDE.md) | 导入公共项目规则，说明共享文件相对路径 |
| [检查脚本](../.agents/check.py) | 用 Python 标准库和 Git 检查文档与技能，显式同步生成入口 |
| [架构导航](../.agents/notes/architecture/runtime.md) | 从用户可见症状追踪持有状态的模块 |
| [连接归属决策](../.agents/notes/decisions/connection-ownership.md) | 记录单账号接管、本机统计与资源配额的取舍 |
| [消费分组决策](../.agents/notes/decisions/consumer-groups.md) | 记录独立展示、缓存、持久化的收益和进度差异 |
| [重放经验](../.agents/notes/lessons-learned/replay.md) | 结合真实实验区分可重放、需要停止及原始证据冲突 |
| `docs/ai-coding.md` | 本指南，含项目审查、使用方式及交付核验摘要 |

两项决策均归纳现行代码，附备选方案、代价、影响和失效条件。未替未来多实例、位移恢复或数据库改造作决定。精简[首页](../README.md)、[文档索引](README.md)、[计划](development-plan.md)、[状态](status.md)，校正[部署](deployment.md)与[验收说明](verification/plan.md)。[面试稿](interview-project.md)仅修正四个过界源码行号。保留全部 17 份历史报告、参考审查与设计专文。

## 双工具使用与验证

从仓库根目录打开项目。按 [Codex 的项目规则](https://developers.openai.com/codex/guides/agents-md/)读取根指令，按 [Skills 发现规则](https://developers.openai.com/codex/skills/)查找 `.agents/skills/`。例如 `$performance-analysis 排查热门房间点赞延迟`。

Claude Code 使用 [`@AGENTS.md` 导入](https://code.claude.com/docs/en/memory)和[项目技能目录](https://code.claude.com/docs/en/skills)。例如 `/performance-analysis 排查热门房间点赞延迟`。每个入口只保留元数据和共享流程引用。未使用符号链接、专属子代理配置、额外依赖或机器级设置。

| 检查 | 结果与范围 |
| --- | --- |
| 格式与引用 | 在 WSL 仓库根目录执行 `python3 .agents/check.py`。本次通过。检查本地内联链接、Markdown 标题、显式锚点、源码行号范围、代码围栏与双端一致性。不自动判定链接语义或外部 URL 可达性 |
| 技能元数据 | 本机 skill-creator 的 `quick_validate.py` 逐个检查 13 个共享技能，全部通过。按简短中文触发描述区分需求、设计、实施、测量与审查 |
| 同步与保护 | 临时 Git 目录中 13 个正反向场景符合预期，包含重复同步、错名、描述漂移、断链、锚点、围栏、导入缺失、手写入口保护与符号链接拒绝。未向仓库加入测试源码 |
| Codex | Windows CLI 0.178.0-alpha.5 的 app-server `skills/list` 在仓库根和 backend 均列出 13 项 repo 技能，描述匹配、启用、无加载错误 |
| Claude Code | Windows 2.1.293 本地 stream-json 初始化清单在根目录列出 13 项，去除 `(project)` 标记后描述一致。沙箱内从 backend 启动未发现项目项，允许 Git 正常识别仓库后在该目录复核 13 项均匹配。仅看到内置 `code-review` 不足以证明加载成功 |
| 行为审查 | 独立只读演练了弹幕 Redis 进度为 1、Kafka 无首次提交、Worker 已落盘的排查。补充日志起点、空分区、未提交与显式零的差别，以及持久化组的独立恢复校验。见[重放经验](../.agents/notes/lessons-learned/replay.md) |
| 未运行与限制 | 本次没有改动业务、依赖和 Compose，未运行 Go、前端、容器、迁移、竞态或压测。工具发现核对未发起付费模型请求，不推断所有技能都能自动命中或完成端到端任务 |

## 维护与自动化建议

1. 在 `.agents/skills/<name>/SKILL.md` 维护流程，名称与目录一致，描述写在单行。使用 Python 3.10 及以上。运行 `python3 .agents/check.py --sync-claude` 后再运行 `python3 .agents/check.py`。改名或删除时人工核对旧入口，脚本不自动删除。
2. 当前人工检查需核对任务范围、契约语义和实际证据。建议在可选 pre-commit 中执行暂存差异检查，拦截凭据、产物及本地测试路径。此次没有安装 Hook 或启用 CI。
3. 若启用 CI，优先在干净检出执行规则脚本、变更文件格式、`go vet`、各命令构建、`npm ci`、类型检查与构建。Compose 用隔离的非敏感配置验证。测试源码仍按本地约定处理，远端不报虚假的用例成功。竞态、隔离故障与长时测量保留真实本地记录。
