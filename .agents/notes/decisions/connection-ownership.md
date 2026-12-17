# 单账号接管与在线人数

**现行，在单 API 范围内有效。** 若引入多 API，先评审票据归属、跨实例通知和人数一致性，发布替代设计后在此链接并标记失效。

## 问题与选择

切换窗口时，旧连接可能仍在退出，新连接已经开始观看。把物理连接数直接展示给用户会重复计算，旧窗口的迟到清理也可能误删新归属。

[一次性票据](../../../backend/internal/realtime/ticket.go)留在签发进程。[Redis 租约](../../../backend/internal/realtime/ownership.go)标识账号归属，续约和释放核对所有者。[本地成员管理](../../../backend/internal/realtime/presence.go)按当前场次维护有效账号，另由[接入配额](../../../backend/internal/realtime/presence.go)约束实际占用。这样既能替换同账号观看，也限制握手和退出期间的资源。

## 代价和影响

| 备选 | 取舍 |
| --- | --- |
| 只累计连接增减 | 实现简单，难以表示同账号接管、失败握手和重复清理 |
| 在数据库常驻房间成员 | 可持久查询，但进程异常退出时仍需判活和过期机制，增加写入与清理负担 |

当前方案依赖 Redis 和本机成员视图。新窗口接管后，[浏览器](../../../frontend/src/realtime.ts)要区分被替换和网络掉线。增加 API 实例不会自动得到全局广播或全局人数。

依据为[领域模型](../../../docs/design/domain-model.md)、[连接协议](../../../docs/design/websocket-protocol.md)和[双窗口、配额及断连实测](../../../docs/verification/reports/ws-presence.md)。
