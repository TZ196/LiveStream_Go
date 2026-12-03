# 后端结构重构的行为对照

2026 年 12 月 3 日。基线为单体 `b7ed84d`。本次任务分支为 `refactor/backend-structure`。验证使用 WSL2 Ubuntu、Go 1.26.8、MySQL 8.4.13、Redis 7.4.7、单 Broker Kafka 4.0.0。每轮新建独立的 Compose 项目、库、卷和随机回环端口，执行现有 V1～V9 迁移。两个 Topic 各 16 分区，每个启用的消费组使用一个成员。API、Worker 和 Go WebSocket 客户端均以 race 检测运行。

## 可重复的进程场景

按双关、仅点赞、仅弹幕、双开的顺序启动真实进程。每组新注册并登录一个账号，创建一间房，使用原 HTTP 路由和 WS 帧格式。互动启用时，客户端凭一次性票据入房，检查首帧 `ROOM_STATE` 的能力字段；双关时房间 HTTP 可用、票据接口返回 404、无任务 Worker 以非零状态退出。

| 开关 | 本场 SQL 点赞明细 / 点击数 / 弹幕明细 | 此时本轮 Kafka 消费位移 |
| --- | --- | --- |
| 双关 | 两项互动均无入口 | Worker 拒绝无任务启动 |
| 仅点赞 | 1 / 3 / 0 | 两个点赞组分别为 2 |
| 仅弹幕 | 0 / 0 / 1 | 三个弹幕组分别为 1 |
| 双开 | 1 / 3 / 1 | 两个点赞组分别为 4，三个弹幕组分别为 2 |

位移列的数值是该组 16 个分区 next offset 的合计，且逐分区检查均追平日志末端。位移在同一轮的不同开关组合间累计；SQL 按本场筛选。点赞同请求发两遍会产生两条 Kafka 记录，弹幕重试可直接核对原结果。两者均检查重试返回同一事件编号。

- 双开时同账号换窗，旧连接收到关闭码 4009，旧窗口清理后 HTTP 人数仍为 1。停止 Worker，在现有连接重发同一批 3 赞和同一条弹幕，核对发送 ACK、点赞绝对数和弹幕广播。Worker 离线时 SQL 为零，Redis 总数、个人数及 HTTP 榜首为 3。重启 Worker 后，SQL 结果见表。
- 用词库命中请求验证 ERROR/CONTENT_BLOCKED，发送前后按全部分区比较弹幕 Topic 的末端合计。正常弹幕另经 MySQL 历史接口读取。仅移除本轮本场的最近缓存，在 Worker 尚未落库期间两次读到 503/CACHE_WARMING，Worker 追上后查询恢复为 200 并包含原请求。
- 关房重开后再投递同一条旧场点赞，等待两组分别追平，新场计数仍为 0。在测试 Topic 放入一条格式错误的点赞记录，实时点赞进入 BLOCKED，Worker 点赞组暂停；通过同一条已建立的连接发送新弹幕并核对广播、历史落库及持久化位移。
- 正常 SIGTERM 时检查进程退出码、竞态输出和清理日志。另对占用 HTTP 连接的 API 和正在消费的 Worker 分别设置极短的 1ns 退出预算，检查非零退出与 `shutdown_incomplete`。该场景验证超时分支，耗时不代表硬实时保证。

## 分步复跑

下表的目录名位于本机 `backend/bin/structure/rounds/`。每次切换代码都在新的隔离项目里，从空卷执行迁移并重跑四种开关。每一行的 `matrix.log` 均包含 API、Worker、客户端和 16 个分区的观测结果。

| 阶段 | 核对内容 | 日志目录 |
| --- | --- | --- |
| 0 | 原始单体，建立 HTTP、WS、Redis、SQL 和位移基线 | `baseline/` |
| 1 | 分别提取 Worker 两条循环，暂停期间仍获 ACK，重启后去重、追平 | `worker/` |
| 2a | 单独迁弹幕分发，复测审核、广播、历史及缓存预热 | `dispatch-chat/` |
| 2b | 单独迁点赞分发，复测计数、榜单与在同一连接上发送弹幕 | `dispatch-like/` |
| 3 | 点赞提交进入业务层，分别复跑基线与本阶段二进制，增加旧场弹幕重放 | `base-repeat/`、`submit-repeat/` |
| 4 | 拆开握手、连接、成员和投递后复跑全套 | `final/` |

阶段 3 首轮在 `submit/matrix.log` 记录到等待 `danmaku-recent-cache` 位移超时。旧验收客户端使用带订阅的业务消费者查询位移。随后改用无订阅的 Kafka 客户端直接发送 OffsetFetch，仍逐分区比较提交位置和日志末端。用相同的只读观察方式复跑原始程序和阶段 3，两者均通过。

最终另用同一客户端分别运行 `b7ed84d` 的原始二进制和最终二进制。原始观测保存在 `evidence-base/observations.jsonl` 和 `evidence-final/observations.jsonl`。各记录 25 个 WS 帧、2 次 Redis 计数读取、4 份 SQL 明细快照和 16 份 Kafka 位移快照，每份位移都含全部 16 个分区。HTTP 记录保留方法、路由、状态与关键响应字段。每轮内部用 ACK 的事件编号关联 SQL 明细，跨轮比较业务结果。四种开关逐项一致，含预热轮询的 HTTP 请求次数随调度变化。

### 故障与并发

| 场景 | 实际观察及证据 |
| --- | --- |
| 暂停 Broker，再用原 ID 重试点赞 | 基线、阶段 3 和最终版本均在约 5 秒后收到同连接随后发送的 PING 对应的 PONG，此前未收到该点赞的 ACK 或 ERROR。恢复后使用同一请求号，核对稳定事件身份及 MySQL 一行 3 赞。见 `fault-base/`、`fault-submit/`、`fault-final/` 的 `fault.log`。 |
| 投影重建 | 仅删除隔离场次 Redis 个人计数字段。榜单返回 503，恢复后 `projection_epoch` 改变、榜单个人数和总数为 3。再次发送原请求，SQL 仍是一行 3 赞。Producer 延迟回调、等待方超时后仍有在途发送、排空前拒绝恢复另由内部竞态用例验证。 |
| 只阻断一个 Worker 组 | 仅为测试写入一个 Topic 身份不匹配的弹幕持久化检查点。`danmaku-persistence` 阻断时，其余四组均追平，两项互动均有 ACK，弹幕可广播，SQL 为 1 行 3 赞、0 条弹幕。仅移除本次检查点并重启 Worker，积压弹幕落库为 1 条。原始程序、阶段 1 的 Worker 二进制和最终版本均通过。见 `group-base/group.log`、`group-worker/group.log`、`fault-final/group.log`。 |
| 旧场和旧连接 | 关房重开后重放旧场点赞及冻结的原弹幕记录。新场计数为 0，新连接收到后续新场广播时未收到旧弹幕，旧场仍只有一条弹幕明细。另外在换窗完成后主动重做旧成员的本机摘除和 Redis 条件释放，新归属仍有效，在线人数为 1。 |
| 慢读连接 | 同场建立两个真实 WebSocket。缩小慢端 TCP 缓冲并在首帧后停止读取，通过实际入队入口填满该连接的有界队列。慢端以 `queue_full` 停用，另一端从 Socket 读到下一条本场弹幕。见 `final/race-internal.log`。 |
| 进程退出 | 最终双开用例正常 SIGTERM 后，API 和 Worker 均以 0 退出。另在 1ns 预算下观测到两个进程均非零退出并记录 `shutdown_incomplete`。见 `final/matrix.log` 与对应进程日志。 |

### Go 检查

最终版本通过 `gofmt`、`go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 及 `go build ./cmd/...`。隔离环境中另以 `-race -p=1` 运行内部包，实际执行 36 个用例，包括真实 60 秒无 Pong 回收、Producer 延迟确认和两个同场 Socket 的慢读隔离。只包含 `no test files` 的包没有执行用例。

一次普通全包检查和最终隔离竞态检查的首次运行中，既有 `TestRedisRetriesShareBudget` 未通过。隔离运行的日志记录在 50ms 预算内只观察到一次尝试。保留失败记录 `final/race-internal-initial.log`。原断言单独连续运行 5 次通过，随后普通全包检查、竞态检查及带中间件的内部包复跑均通过。Redis 客户端配置与该用例的断言沿用基线。

## 本机复测入口

测试源码和原始日志按项目约定仅保留在任务工作树。以下从 `backend/` 运行。每轮使用新的标签，`prepare` 启动隔离中间件并构建四个命令，`check` 运行上述进程矩阵，`extra` 运行内部包的竞态用例，`down` 清理本轮容器、卷和临时凭据。

使用新的标签运行。含有意注入的坏记录的四开关环境与发布故障环境分别建立。

~~~bash
python3 bin/structure/round.py prepare review-matrix
python3 bin/structure/round.py check review-matrix
python3 bin/structure/round.py extra review-matrix
python3 bin/structure/round.py down review-matrix

python3 bin/structure/round.py prepare review-fault
python3 bin/structure/round.py fault review-fault
python3 bin/structure/round.py group review-fault
python3 bin/structure/round.py down review-fault

# 在本机重新比对已记录的基线和最终观测
python3 bin/structure/compare.py evidence-base evidence-final
~~~

四种开关中的 HTTP 客户端和 Gorilla WebSocket 客户端通过回环网络访问真实进程。此轮验证范围为单 API、单 Worker、单 Broker 下的行为与失败路径。测试源码和原始日志按项目约定保留在执行验证的工作树，新的远程检出可构建程序，复跑上述本地脚本需使用该工作树。[后端源码导航](../../../backend/ARCHITECTURE.md) · [可靠性设计](../../design/reliability.md)
