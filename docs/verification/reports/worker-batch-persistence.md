# Worker 批量持久化交付记录

## 2026-12-03 满 500 条的批量事务

点赞和弹幕 Worker 的默认上限由 50 条改为 500 条 Kafka 记录。首条等待 50 毫秒或累计达到 1 MiB 也会刷新。低流量、停机收尾和字节边界处都使用同一个批量入口。旧的 `PersistLike`、弹幕 `Persist`、逐条写库与逐条提交位移的回退已删除。每条事件仍保留自己的身份与业务效果。[默认配置](../../../backend/internal/config/config.go) · [点赞仓储](../../../backend/internal/likes/persistence.go) · [弹幕仓储](../../../backend/internal/danmaku/persistence_batch.go)

### 实测环境与结果

WSL2，Go 1.26.8，两个独立 Compose 项目使用空卷和回环随机端口，运行 MySQL 8.4.13、Redis 7.4.7 和单节点 Kafka 4.0.0。迁移命令在各隔离库从 V1 执行到 V9，两个 Topic 各 16 个分区。API 和 Worker 均以竞态检查构建。满批场景先向指定 Kafka 分区生产消息，再启动真实 Worker。只在故障验证库安装触发器，分别记录已提交的检查点和注入可解除的 SQL 写入错误。

| 场景 | 实际结果 |
| --- | --- |
| 点赞和弹幕各积压 500 条 | 两个组在分区 0 的第一笔 MySQL 检查点均从 0 到 500，分别只写一次检查点。Kafka 位移均为 500。500 条点赞各含 3 次点击，保存 500 行、合计 1500 赞。弹幕保存 500 行 |
| 500 条弹幕的第 250 条格式错误 | 4 个弹幕持久化成员，记录在同一分区。第三次尝试提交 499 条正常明细及 1 条隔离。MySQL 只推进一次检查点，Kafka 从 508 到 1008 |
| 点赞检查点写入失败，弹幕隔离表写入失败 | 两批事务的新增明细均为 0，点赞 Inbox 仍有 500 条，异常表仍为空。两个组分区 0 的 MySQL 与 Kafka 均停在 500，点赞分区 1 仍无提交 |
| 解除上述故障 | Worker 自动重开并追平。跨分区与新旧格式重放后有 502 行点赞、1503 次点击。弹幕有 502 条正常明细，格式错误和缺失用户外键登记 2 条 INVALID_EVENT，身份冲突登记 1 条 EVENT_CONFLICT，三条均记录 3 次尝试 |
| MySQL 已提交，Kafka 从已知旧位置重放 | 停止 Worker，将隔离 Kafka 的两个组分区 0 置回已知位置 500。补齐原本缺失的用户并标记对应异常为已处置，再启动 Worker。重放后的明细、总数和隔离行数均一致，人工处置状态得到保留。同一隔离位置输入不同字节时仓储返回阻断 |
| 两条正常点赞中间夹一条与历史身份冲突的点赞 | 三条均未产生新明细，MySQL 与 Kafka 的点赞分区 0 均停在批次起点 503。同一 Worker 中弹幕组继续写入第 503 条正常弹幕 |
| API、Worker 与 WebSocket 客户端回归 | 两项互动均关、单开点赞、单开弹幕和双开四种组合通过。Worker 暂停期间仍能收到 Broker 接受确认，重启并重发后最终 3 赞、1 条弹幕。正常停机与极短退出预算两种路径均符合预期 |

### 缓冲池与性能口径

项目 Compose 沿用镜像的缓冲池设置。在隔离 MySQL 上执行以下查询，结果为 `8.4.13`、`134217728` 字节、`128` MiB、`1`。原开发库核对时为停止状态。测试仅衡量事务结果与位移，尚无不同缓冲池容量的吞吐或延迟对照。热点表和索引页反复从磁盘读入时，增大缓冲池可减少这部分 I/O。[MySQL 8.4 缓冲池说明](https://dev.mysql.com/doc/refman/8.4/en/innodb-buffer-pool.html)

```sql
SELECT VERSION(), @@GLOBAL.innodb_buffer_pool_size,
       @@GLOBAL.innodb_buffer_pool_size / 1048576 AS pool_mib,
       @@GLOBAL.innodb_flush_log_at_trx_commit;
```

### 检查与复现

在 `backend/` 执行 `go vet ./...`、`go test -count=1 ./...`、`go test -race -count=1 ./...` 和 `go build ./cmd/api ./cmd/migrate ./cmd/worker`。普通与竞态测试执行了点赞事件及弹幕事件、审核用例。其他无本地用例的包会显示 `no test files`。需要服务的矩阵和故障用例另在上面的隔离环境运行。

按仓库约定，测试、观测数据和隔离配置只保存在本地工作树。以下命令在 `backend/` 执行，使用新的项目与卷。原始日志在 `bin/batch/rounds/<轮次>/` 下的 `matrix.log`、`focused.log` 和 `mixed500.log`。故障用例先初始化业务数据和检查点，随后 499 加 1 的满批用例接续同一轮验证。

```bash
python3 bin/batch/round.py prepare matrix-new
python3 bin/batch/round.py check matrix-new
python3 bin/batch/round.py down matrix-new
python3 bin/batch/round.py prepare fail-new
python3 bin/batch/round.py focused fail-new
python3 bin/batch/round.py mixed500 fail-new
python3 bin/batch/round.py down fail-new
```

数据库提交后首次 Kafka 位移完全缺失、Topic 身份改变或所需日志过期时，既有启动检查仍要求先核对恢复依据。本轮重放实验使用可核实的旧位移。长时容量与多机故障仍待专项验证。

## 2026-11-30 初版交付记录

日期：2026-11-30。基线：main / `b7ed84d`。任务分支：`feat/worker-batch-persistence`。原工作区三处未提交编辑保持原样，本轮在独立 worktree 完成。

用户明确要求不测试或压测。本报告只记录实现、源码核对及格式、静态、构建检查；没有运行应用、连接数据库、执行迁移或启动中间件。历史测试与性能记录不作为本轮批量实现的验证证据。

### 实现范围

点赞、弹幕 Worker 使用新增批量消费入口，API 的实时组、弹幕最近缓存组继续走原入口。每个现有成员独立缓冲，一个批次完成后再开始下一批；Topic、Key、组名、分区数、消息格式和数据库结构不变。点赞 Inbox 保留，明细逐事件保存，不把多条请求汇总成一条而丢失身份。

| 配置 | 默认值 | 校验 |
| --- | --- | --- |
| LIVESTREAM_WORKER_BATCH_SIZE | 50 条 | 1–1000 |
| LIVESTREAM_WORKER_BATCH_WAIT | 50ms | 大于零且不超过 1s |
| LIVESTREAM_WORKER_BATCH_MAX_BYTES | 1048576 | 65536–16777216 字节 |

数量、从首条起的等待、消息字节任一达到便刷新，不随新消息重置计时。字节统计 Key、Value 和 Headers，不是进程 RSS；Kafka SDK 对象、接收缓冲及异常原值另占空间。字节边界至多多取一条，该条单独刷新且与主批共用期限；单条本身超限也不丢弃，交由现有解码/异常规则处理。没有跨批保留尚未完成的分区消息后提前允许再均衡。

### 数据与故障边界

正常点赞批次在一笔事务执行 Inbox 多行 INSERT、事件明细多行 INSERT、涉及分区的检查点批量更新。正常弹幕批次通过 GORM 多行 INSERT 保存完整消息，再在同一事务更新检查点。SQL 参数绑定，不将用户内容拼接进 SQL。检查点固定分区顺序并使用 GREATEST 禁止回退。

数据库事务成功后才调用 CommitRecords，分别提交批内各分区的最高已完成记录加一。位移提交失败不撤销已提交的 SQL，也不重新生成业务编号；结束消费会话后依靠既有启动核对及幂等规则处理。正常完成后减少在途计数；退出报告使用原子计数，不并发读取处理切片。

重复键或明确的数据约束错误导致整笔批量事务先回滚，再按原消费顺序逐条处理。点赞沿用 PersistLike 的指纹核对与失败停止；弹幕沿用 processRecord 的有限重试、完整事件比较和 failed_events 隔离。只有已处理或可靠隔离的前缀可以提交，不跨过失败消息。临时断连、死锁、缺表等错误不拆成大量逐条 SQL，正常批次最多三次尝试，退避为 200/400ms。

批次总处理期限从第一条入批开始计算十秒，包含凑批、解码、写库、重试、逐条回退、溢出单条及 Kafka 提交，不为每条回退记录重新计时。BlockRebalanceOnPoll 持续保护本次已取记录，直到实际处理返回才 AllowRebalance。停止拉取与实际处理生命周期分开；全局退出期限到达时取消处理 Context，但仍观察真实任务完成，未完成时保留共享池并异常退出。

参考吸收范围为 REF-05；保留 ISSUE-03 的事务后提交与 ISSUE-04 的会话所有权边界。参考项目代码不是构建或运行依赖。驱动行为核对基于本地 franz-go 1.20.4 的 PollRecords、AllowRebalance、CommitRecords 和 GORM 1.31.2 的 CreateInBatches 源码，没有升级依赖。

### 主要文件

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

### 实际检查

在任务 worktree 的 backend 目录执行 `go vet ./...`、`go build ./...`，均返回 0。修改的 Go 文件已执行 gofmt，格式、git diff --check 与文档引用检查通过。初次静态检查无法确认条件式 Context 取消路径，已改为首条后一次创建、明确 defer cancel，再完成上述检查；没有使用忽略指令屏蔽。最终提交和推送状态以本轮交付说明为准。

| 检查 | 本轮范围 |
| --- | --- |
| Go 格式、静态检查与构建 | 通过，不代表业务运行验证；原始输出在 /tmp/livestream-worker-batch-vet.log 与 /tmp/livestream-worker-batch-build.log |
| 原工作区编辑、依赖版本、测试与凭据排除 | 核对，不上传本机私有配置 |
| 单元、集成、竞态、故障注入、进程验证 | 按用户要求未运行 |
| 性能、延迟、吞吐量、长期负载 | 按用户要求未测量，无性能提升数字 |
| API/Worker 启动与数据库迁移 | 未执行，无部署或数据操作 |

### 保留的限制

- 重复较多或坏消息较多时会回退单条事务，本轮未量化回退比例和吞吐影响。
- 数据库已成功、Kafka 提交失败时仍可能重放；不承诺端到端 Exactly Once。
- 首次 Kafka 提交位置缺失等既有恢复保护没有修改；不能据此宣称任意故障均自动恢复。
- Context 仍是协作取消，退出超时不代表所有底层工作已终止。
- 当前开发库此前核实为 V8，代码要求 V9；本轮没有再次连接核对或代为升级。
- 新批量路径的运行、故障、并发和恢复行为未实测，配置阈值不作为容量承诺。

运行入口保持在 backend 中执行 `go run ./cmd/worker`，需要原有 MySQL、Kafka 和数据库版本前置条件。API 实时广播不等待 Worker 批次提交。
