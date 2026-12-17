# 根据症状找负责状态的代码

基于当前单 API 和独立 Worker。这里只索引边界，字段和业务约束由[专属设计](../../../docs/README.md#设计索引)维护。入口变化时同步本页。

| 现象 | 先找谁 | 继续核对 |
| --- | --- | --- |
| 能登录却打不开房间 | [路由及鉴权](../../../backend/internal/httpserver/server.go)、[用户](../../../backend/internal/user/service.go) | [房间事务](../../../backend/internal/room/repository.go)维护固定房间和每次开播的独立场次。页面路由相同也可能已换场 |
| 能签票却无法观看 | [握手](../../../backend/internal/realtime/handshake.go)和[本机成员](../../../backend/internal/realtime/presence.go) | 票据在签发进程，归属在 Redis，观众列表在进程内。参见[账号接管决策](../decisions/connection-ownership.md) |
| 已接受但页面没更新 | [API 组装](../../../backend/cmd/api/main.go)与[观众消费](../../../backend/internal/distribution) | 点赞看投影版本和合并推送，弹幕看当场分发和慢连接。再查[前端会话](../../../frontend/src/realtime.ts)是否已切换 |
| 实时可见但历史为空 | [Worker](../../../backend/cmd/worker/main.go)的两个持久化循环 | 按 Topic、分区和消费组核对业务明细、异常与检查点。参见[分组与重放](../decisions/consumer-groups.md) |
| 历史有弹幕但最近页为空 | [最近查询](../../../backend/internal/danmaku/recent.go)和[缓存恢复](../../../backend/internal/danmaku/recent_recovery.go) | 先核对可信接收时间、场次和窗口，再查独立缓存组、预热锁、持久化检查点与未解决异常 |

定位时保留脱敏的请求号、事件号、场次和分区位置。数据库行数、消费组积压和客户端实际收包分别取证。详细调用链见[后端源码导航](../../../backend/ARCHITECTURE.md)。
