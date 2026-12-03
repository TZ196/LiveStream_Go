# 后端结构重构的行为对照

2026 年 12 月 3 日。基线为单体 `b7ed84d`。本次任务分支为 `refactor/backend-structure`。验证使用 WSL2 Ubuntu、Go 1.26.8、MySQL 8.4.13、Redis 7.4.7、单 Broker Kafka 4.0.0。每轮新建独立的 Compose 项目、库、卷和随机回环端口，执行现有 V1～V9 迁移。两个 Topic 各 16 分区，每个启用的消费组使用一个成员。API、Worker 和 Go WebSocket 客户端均以 race 检测运行。

## 可重复的进程场景

按双关、仅点赞、仅弹幕、双开的顺序启动真实进程。每组新注册并登录一个账号，创建一间房，使用原 HTTP 路由和 WS 帧格式。互动启用时，客户端凭一次性票据入房，检查首帧 `ROOM_STATE` 的能力字段；双关时房间 HTTP 可用、票据接口返回 404、无任务 Worker 以非零状态退出。

| 开关 | 本场 SQL 点赞明细 / 点击数 / 弹幕明细 | 此时本轮 Kafka 消费位移 |
| --- | --- | --- |
| 仅点赞 | 1 / 3 / 0 | 两个点赞组分别为 2 |
| 仅弹幕 | 0 / 0 / 1 | 三个弹幕组分别为 1 |
| 双开 | 1 / 3 / 1 | 两个点赞组分别为 4，三个弹幕组分别为 2 |

每个数都是该组 16 个分区 next offset 的合计，且逐分区检查均追平日志末端。位移在同一轮的不同开关组合间累计；SQL 按本场筛选。点赞同请求发两遍会产生两条 Kafka 记录，弹幕重试可直接核对原结果。两者均检查重试返回同一事件编号。

- 双开时同账号换窗，旧连接收到关闭码 4009，旧窗口清理后 HTTP 人数仍为 1。停止 Worker，在现有连接重发同一批 3 赞和同一条弹幕，核对发送 ACK、点赞绝对数和弹幕广播。Worker 离线时 SQL 为零，Redis 总数、个人数及 HTTP 榜首为 3。重启 Worker 后，SQL 结果见表。
- 用词库命中请求验证 ERROR/CONTENT_BLOCKED，发送前后按全部分区比较弹幕 Topic 的末端合计。正常弹幕另经 MySQL 历史接口读取。仅移除本轮本场的最近缓存，在 Worker 尚未落库期间两次读到 503/CACHE_WARMING，Worker 追上后查询恢复为 200 并包含原请求。
- 关房重开后再投递同一条旧场点赞，等待两组分别追平，新场计数仍为 0。在测试 Topic 放入一条格式错误的点赞记录，实时点赞进入 BLOCKED，Worker 点赞组暂停；通过同一条已建立的连接发送新弹幕并核对广播、历史落库及持久化位移。
- 正常 SIGTERM 时检查进程退出码、竞态输出和清理日志。另对占用 HTTP 连接的 API 和正在消费的 Worker 分别设置极短的 1ns 退出预算，检查非零退出与 `shutdown_incomplete`。该场景验证超时分支，耗时不代表硬实时保证。

## 本机复测入口

测试源码和原始日志按项目约定仅保留在任务工作树。以下从 `backend/` 运行。每轮使用新的标签，`prepare` 启动隔离中间件并构建四个命令，`check` 运行上述进程矩阵，`extra` 运行内部包的竞态用例，`down` 清理本轮容器、卷和临时凭据。

```bash
python3 bin/structure/round.py prepare baseline
python3 bin/structure/round.py check baseline
python3 bin/structure/round.py extra baseline
python3 bin/structure/round.py down baseline
```

基线本轮实测通过。原始记录位于本机 `backend/bin/structure/rounds/baseline/` 的 `matrix.log`、`race-internal.log`、各进程日志及迁移日志。内部包用例另行覆盖 Producer 延迟回调与排空、等待取消、首帧写出、重复清理及满队列慢连接。源码导航见 [后端结构](../../../backend/ARCHITECTURE.md)，业务和故障口径见 [可靠性设计](../../design/reliability.md)。
