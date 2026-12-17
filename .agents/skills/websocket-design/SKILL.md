---
name: websocket-design
description: 改动房间票据、握手、账号替换、在线人数、心跳、慢连接或消息广播时使用。
---

# 从票据追到最后一次清理

1. 对照[连接协议](../../../docs/design/websocket-protocol.md)追踪 [HTTP 签票](../../../backend/internal/httpserver/realtime.go)、[一次性票据](../../../backend/internal/realtime/ticket.go)和[握手](../../../backend/internal/realtime/handshake.go)。逐个核对功能开关、Origin、身份与票据到期、场次、配额和升级失败释放。禁止在 URL 放 Bearer 令牌或在日志留票据。
2. 对照[租约](../../../backend/internal/realtime/ownership.go)与[成员状态](../../../backend/internal/realtime/presence.go)画出同账号 A→B 的交接。区分物理连接和本场有效账号。验证 A 的迟到清理不能释放 B 的租约、扣减 B 的人数或向新场广播。
3. 分开检查[读循环](../../../backend/internal/realtime/connection.go)、[写循环](../../../backend/internal/realtime/delivery.go)和[场次分发](../../../backend/internal/realtime/danmaku_delivery.go)。核对最大帧、读写期限、Ping/Pong、队列容量及满载策略。禁止绕开唯一业务写循环或用无限 goroutine 消化积压。
4. 沿正常离场、连接超时、租约失效、关房和服务退出逐项核对取消、移除、关闭与配额归还。客户端区分自动重连与显式重新进入，避免两个窗口循环接管。

**验收** 两账号、同账号双窗口、慢读和同房重开分别记录人数、通知、旧连接资源回收和同场收包。并发路径加竞态检测。参照[既有证据](../../../docs/verification/reports/ws-presence.md)设计复测，单机结果只适用于当前单 API。
