# LiveStream 当前状态

更新于 2026 年 12 月 3 日。本轮在 `b7ed84d` 基础上按业务整理后端，任务分支为 `refactor/backend-structure`。四种互动开关在独立 V9 库、Redis 和 Kafka 中完成前后对照。[运行说明](deployment.md) · [源码入口](../backend/ARCHITECTURE.md) · [本轮报告](verification/reports/backend-structure.md)

## 当前进度

| 范围 | 状态 |
| --- | --- |
| 用户与房间 | 注册登录、JWT、刷新恢复、创建/筛选/详情、结束与重新开播 |
| 原点赞 | 保留 500 毫秒批次、200 毫秒总数、前 100 名及本人累计、独立两组；正常重启核验及异常全量恢复沿用原实现 |
| 弹幕 | 独立 Topic、实时组与持久化组；80 条文件词库及 AC；每用户每房间 10 秒/10 次；两个业务消费组的永久坏消息可分别隔离。另有独立最近缓存消费组 |
| 共享连接与前端 | 同账号只保留一条有效直播连接。Redis 负责归属租约，RoomHub 负责本地替换和在线人数。已接入统计接口、页面展示、退出提示与连接配额 |
| 直播页面 | 左侧本地图片演示画面，点赞总数在头像旁；右侧上榜单、下聊天；审核拒绝只短提示并移出本地队列，隐藏队列明细和数量；未知结果保留原 ID 与简洁核对入口，手机纵向布局 |
| 数据版本 | 代码要求 V9，本轮只在隔离库执行已有迁移。11 月 30 日记录的原开发库版本为 V8 |
| 最近弹幕缓存 | 每场最多缓存 300 条；场次恢复合并、TTL 随机抖动、短期否定缓存、单进程查询限流和预热退避已接入；隔离环境验证及未覆盖项见[报告](verification/reports/recent-danmaku.md) |
| 接收时间 | V9 增加可空服务端接收时间，新事件采用 V2；旧事件不填充推测值，升级与验证情况见数据设计与报告 |
| 测试管理 | 现有及新增测试源码保留本地，新检出不包含这些用例 |
| 超时与退出 | 统一 Redis Context 网络期限；房间和榜单等待可取消；Producer 有界等待及真实排空；HTTP 写出和 WS 接入预算；API/Worker 共享退出期限。实测与剩余边界见[报告](verification/reports/backend-timeouts.md) |
| 后端结构 | Worker 按业务持久化，API 的观众消费归入 `distribution`，点赞由 `likes.Service.Submit` 提交，握手、连接生命周期和成员状态分别维护 |
| 部署与测量 | 中间件 Compose、两个宿主入口；已做真实浏览器及短时负载，应用镜像和长时容量仍待后续 |

## 验证入口

本轮核对了四种互动开关、重复请求、单消费组阻断、发布结果未知、投影重建、换窗与进程退出。分步复跑、原始记录位置和本机复测入口见[后端结构验证](verification/reports/backend-structure.md)。上一轮的超时与退出边界见[历史报告](verification/reports/backend-timeouts.md)。

见[弹幕、AC 和业务隔离报告](verification/reports/danmaku.md)的整理、主干合并、本地启动及直播页面增补。页面改版通过前端本地用例、类型检查和构建；真实 Chrome 核对桌面布局、审核提示、改后发送、点赞及五次原 ID 重试后的核对；手机 390 像素无横向溢出。显示边界和关房画面使用浏览器夹具单独核对，本次未测性能容量。原后端验证保留各自执行范围。

最近缓存检查见[独立验证报告](verification/reports/recent-danmaku.md)；历史报告不作为本轮复测证据。

连接归属和在线人数见 [验证报告](verification/reports/ws-presence.md) 与 [面试问答](interview-ws-presence.md)。

历史依据：[点赞恢复](verification/reports/like-recovery.md)、[精简重构](verification/reports/backend-refactor.md)、[初版点赞](verification/reports/likes-chain.md)、[P1a](verification/reports/p1a.md)、[P1b](verification/reports/p1b.md)、[P2](verification/reports/p2.md)。历史报告不作为本轮复测证据。

## 待解决问题

| 编号 | 问题与下一步 |
| --- | --- |
| TODO-01 | 旧场消息不进入新场已验证；关房在途操作最终完成屏障、旧点赞长期结果查询仍待设计 |
| TODO-02 | 单 API 人数及连接配额已接入。跨实例共享票据、跨 API 业务广播、全局人数及严格交接时序待多实例阶段 |
| TODO-03 | 弹幕隔离已接入，但自动修复/管理界面、点赞异常隔离、保留期/磁盘阈值自动停写及公网长时负载未交付 |
| TODO-04 | 弹幕请求身份变化采用五分钟保守保护；无原冻结记录且无 SQL 结果的旧请求可能长期未确认，不提供 Outbox 保证 |
| TODO-05 | 最近缓存的 Redis 重启、持续故障、并发恢复、浏览器滚动及缓存消费组日志过期仍待验证；整体 Redis 容量与负载仍未测量 |
| TODO-06 | 原弹幕实时组在 Redis 处理进度大于零、Kafka 尚无首次提交位置时会 BLOCKED，强制结束隔离进程后已复现；需另行设计领先区间去重核验，本轮不改变恢复规则 |
| TODO-07 | 点赞重建期限耗尽可能残留未启用投影版本；有效版本不受影响，过期版本清理与长时退出尾延迟待后续维护和测量 |

## 下一步

运行当前版本前按 [运行说明](deployment.md) 核对并处理迁移版本。下一步按 [开发计划](development-plan.md) 补点赞异常隔离、弹幕首次提交恢复边界与最近缓存故障验证；连接容量和热门房间广播以实际测量为依据。
