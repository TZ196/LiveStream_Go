# Worker 批量持久化交付记录

日期：2026-11-30。基线：main / `b7ed84d`。任务分支：`feat/worker-batch-persistence`。原工作区三处未提交编辑保持原样，本轮在独立 worktree 完成。

用户明确要求不测试或压测。本报告只记录实现、源码核对及格式、静态、构建检查；没有运行应用、连接数据库、执行迁移或启动中间件。历史测试与性能记录不作为本轮批量实现的验证证据。

## 实现范围

点赞、弹幕 Worker 使用新增批量消费入口，API 的实时组、弹幕最近缓存组继续走原入口。每个现有成员独立缓冲，一个批次完成后再开始下一批；Topic、Key、组名、分区数、消息格式和数据库结构不变。点赞 Inbox 保留，明细逐事件保存，不把多条请求汇总成一条而丢失身份。

| 配置 | 默认值 | 校验 |
| --- | --- | --- |
| LIVESTREAM_WORKER_BATCH_SIZE | 50 条 | 1–1000 |
| LIVESTREAM_WORKER_BATCH_WAIT | 50ms | 大于零且不超过 1s |
| LIVESTREAM_WORKER_BATCH_MAX_BYTES | 1048576 | 65536–16777216 字节 |

数量、从首条起的等待、消息字节任一达到便刷新，不随新消息重置计时。字节统计 Key、Value 和 Headers，不是进程 RSS；Kafka SDK 对象、接收缓冲及异常原值另占空间。字节边界至多多取一条，该条单独刷新且与主批共用期限；单条本身超限也不丢弃，交由现有解码/异常规则处理。没有跨批保留尚未完成的分区消息后提前允许再均衡。

## 数据与故障边界

正常点赞批次在一笔事务执行 Inbox 多行 INSERT、事件明细多行 INSERT、涉及分区的检查点批量更新。正常弹幕批次通过 GORM 多行 INSERT 保存完整消息，再在同一事务更新检查点。SQL 参数绑定，不将用户内容拼接进 SQL。检查点固定分区顺序并使用 GREATEST 禁止回退。

数据库事务成功后才调用 CommitRecords，分别提交批内各分区的最高已完成记录加一。位移提交失败不撤销已提交的 SQL，也不重新生成业务编号；结束消费会话后依靠既有启动核对及幂等规则处理。正常完成后减少在途计数；退出报告使用原子计数，不并发读取处理切片。

重复键或明确的数据约束错误导致整笔批量事务先回滚，再按原消费顺序逐条处理。点赞沿用 PersistLike 的指纹核对与失败停止；弹幕沿用 processRecord 的有限重试、完整事件比较和 failed_events 隔离。只有已处理或可靠隔离的前缀可以提交，不跨过失败消息。临时断连、死锁、缺表等错误不拆成大量逐条 SQL，正常批次最多三次尝试，退避为 200/400ms。

批次总处理期限从第一条入批开始计算十秒，包含凑批、解码、写库、重试、逐条回退、溢出单条及 Kafka 提交，不为每条回退记录重新计时。BlockRebalanceOnPoll 持续保护本次已取记录，直到实际处理返回才 AllowRebalance。停止拉取与实际处理生命周期分开；全局退出期限到达时取消处理 Context，但仍观察真实任务完成，未完成时保留共享池并异常退出。

参考吸收范围为 REF-05；保留 ISSUE-03 的事务后提交与 ISSUE-04 的会话所有权边界。参考项目代码不是构建或运行依赖。驱动行为核对基于本地 franz-go 1.20.4 的 PollRecords、AllowRebalance、CommitRecords 和 GORM 1.31.2 的 CreateInBatches 源码，没有升级依赖。

## 主要文件

| 文件 | 改动 |
| --- | --- |
| backend/internal/config/config.go | WorkerBatch、读取及参数校验，API 不读取批量参数 |
| backend/internal/likes/kafka_consumer.go | 独立批次收集、共享期限、正常批量/异常逐条路径、在途计数 |
| backend/internal/likes/kafka_group.go | 持久化组批量入口与剩余消息汇总 |
| backend/internal/likes/persistence.go | Inbox/明细多行写入及多分区检查点，同一事务 |
| backend/internal/danmaku/kafka_consumer.go | Worker 专用批量入口、可靠隔离回退、逐事件持久化指标与组积压采样 |
| backend/internal/danmaku/persistence.go | GORM 批量消息写入与同事务检查点 |
| backend/cmd/worker/main.go | 组装批量入口；共享退出期限取消处理；剩余批内消息日志 |
| backend/configs/.env.example | 三项 Worker 配置样例，未修改本机私有 .env |

设计、部署、参考吸收说明、项目状态和文档导航同步更新。没有添加测试文件、全局任务池或新业务包。

## 实际检查

在任务 worktree 的 backend 目录执行 `go vet ./...`、`go build ./...`，均返回 0。修改的 Go 文件已执行 gofmt，格式、git diff --check 与文档引用检查通过。初次静态检查无法确认条件式 Context 取消路径，已改为首条后一次创建、明确 defer cancel，再完成上述检查；没有使用忽略指令屏蔽。最终提交和推送状态以本轮交付说明为准。

| 检查 | 本轮范围 |
| --- | --- |
| Go 格式、静态检查与构建 | 通过，不代表业务运行验证；原始输出在 /tmp/livestream-worker-batch-vet.log 与 /tmp/livestream-worker-batch-build.log |
| 原工作区编辑、依赖版本、测试与凭据排除 | 核对，不上传本机私有配置 |
| 单元、集成、竞态、故障注入、进程验证 | 按用户要求未运行 |
| 性能、延迟、吞吐量、长期负载 | 按用户要求未测量，无性能提升数字 |
| API/Worker 启动与数据库迁移 | 未执行，无部署或数据操作 |

## 保留的限制

- 重复较多或坏消息较多时会回退单条事务，本轮未量化回退比例和吞吐影响。
- 数据库已成功、Kafka 提交失败时仍可能重放；不承诺端到端 Exactly Once。
- 首次 Kafka 提交位置缺失等既有恢复保护没有修改；不能据此宣称任意故障均自动恢复。
- Context 仍是协作取消，退出超时不代表所有底层工作已终止。
- 当前开发库此前核实为 V8，代码要求 V9；本轮没有再次连接核对或代为升级。
- 新批量路径的运行、故障、并发和恢复行为未实测，配置阈值不作为容量承诺。

运行入口保持在 backend 中执行 `go run ./cmd/worker`，需要原有 MySQL、Kafka 和数据库版本前置条件。API 实时广播不等待 Worker 批次提交。
