# LiveStream 当前状态

更新于 2026 年 12 月 4 日。后端按业务整理，Worker 批量写库，点赞在发布前固定首次提交的数量。[运行说明](deployment.md) · [源码入口](../backend/ARCHITECTURE.md)

## 当前进度

| 范围 | 状态 |
| --- | --- |
| 用户与房间 | 注册登录、JWT、刷新恢复、创建/筛选/详情、结束与重新开播 |
| 点赞 | 客户端按 500 毫秒形成批次。入口固定同号请求的次数，Worker 批量隔离格式错误及可核实的冲突，实时计数与恢复采用同一原版。房间总数、个人数、前 100 名已核对 |
| 弹幕 | 独立 Topic、实时组与持久化组；80 条文件词库及 AC；每用户每房间 10 秒/10 次；两个业务消费组的永久坏消息可分别隔离。另有独立最近缓存消费组 |
| 共享连接与前端 | 同账号只保留一条有效直播连接。Redis 负责归属租约，RoomHub 负责本地替换和在线人数。已接入统计接口、页面展示、退出提示与连接配额 |
| 直播页面 | 左侧本地图片演示画面，点赞总数在头像旁；右侧上榜单、下聊天；审核拒绝只短提示并移出本地队列，隐藏队列明细和数量；未知结果保留原 ID 与简洁核对入口，手机纵向布局 |
| 数据版本 | 代码要求 V9，本轮只在隔离库执行已有迁移。11 月 30 日记录的原开发库版本为 V8 |
| 最近弹幕缓存 | 每场最多缓存 300 条；场次恢复合并、TTL 随机抖动、短期否定缓存、单进程查询限流和预热退避已接入；隔离环境验证及未覆盖项见[报告](verification/reports/recent-danmaku.md) |
| 接收时间 | V9 增加可空服务端接收时间，新事件采用 V2；旧事件不填充推测值，升级与验证情况见数据设计与报告 |
| 测试管理 | 现有及新增测试源码保留本地，新检出不包含这些用例 |
| 超时与退出 | 统一 Redis Context 网络期限；房间和榜单等待可取消；Producer 有界等待及真实排空；HTTP 写出和 WS 接入预算；API/Worker 共享退出期限。实测与剩余边界见[报告](verification/reports/backend-timeouts.md) |
| Worker 批量写库 | 默认 500 条、50 毫秒或 1 MiB 刷新。重复在批内核对，点赞、弹幕各自在本批事务内保存正常明细和已确认异常。隔离 V9 实际跑过满批、故障、重放与互动开关场景。[报告](verification/reports/worker-batch-persistence.md) |
| 后端结构 | Worker 按业务持久化，API 的观众消费归入 `distribution`，点赞由 `likes.Service.Submit` 提交，握手、连接生命周期和成员状态分别维护 |
| 部署与测量 | 已在隔离 Compose 环境用同一应用镜像运行一个 API 和一个 Worker。十人双房网页验收通过，1,000 人同房、每秒 10 条弹幕时，180 万次应收广播全部到达。各档的发送确认、观众收帧与写库分别核对。[分档实测](verification/reports/monolith-interaction-ladder.md) |

## 验证入口

Redis 停机期间 Worker 追平、AOF 保留时继续使用原计数、数据清空后从 3 赞恢复到 7 赞的实测见[恢复报告](verification/reports/like-recovery.md#2026-12-03-后端整合后的-redis-故障复测)。

本轮 [Worker 批量写库报告](verification/reports/worker-batch-persistence.md) 包含各组满 500 条后的首个检查点、同号 3/4 赞的取值、故障期间两端位移、恢复后的明细和 InnoDB 缓冲池实测值。

结构整理的四种开关、重复请求、换窗及退出验证见[结构报告](verification/reports/backend-structure.md)。此前各项超时和退出检查见[超时报告](verification/reports/backend-timeouts.md)。

见[弹幕、AC 和业务隔离报告](verification/reports/danmaku.md)的整理、主干合并、本地启动及直播页面增补。页面改版通过前端本地用例、类型检查和构建；真实 Chrome 核对桌面布局、审核提示、改后发送、点赞及五次原 ID 重试后的核对；手机 390 像素无横向溢出。显示边界和关房画面使用浏览器夹具单独核对，本次未测性能容量。原后端验证保留各自执行范围。

最近缓存检查见[独立验证报告](verification/reports/recent-danmaku.md)；历史报告不作为本轮复测证据。

连接归属和在线人数见 [验证报告](verification/reports/ws-presence.md) 与 [面试问答](interview-ws-presence.md)。

历史依据：[点赞恢复](verification/reports/like-recovery.md)、[精简重构](verification/reports/backend-refactor.md)、[初版点赞](verification/reports/likes-chain.md)、[P1a](verification/reports/p1a.md)、[P1b](verification/reports/p1b.md)、[P2](verification/reports/p2.md)。历史报告不作为本轮复测证据。

## 待解决问题

| 编号 | 问题与下一步 |
| --- | --- |
| TODO-01 | 旧场消息不进入新场已验证；关房在途操作最终完成屏障、旧点赞长期结果查询仍待设计 |
| TODO-02 | 单 API 人数及连接配额已接入。跨实例共享票据、跨 API 业务广播、全局人数及严格交接时序待多实例阶段 |
| TODO-03 | 点赞与弹幕已接入异常隔离。自动修复、管理界面、保留期/磁盘阈值自动停写及公网长时负载未交付 |
| TODO-04 | 弹幕请求身份变化采用五分钟保守保护；无原冻结记录且无 SQL 结果的旧请求可能长期未确认，不提供 Outbox 保证 |
| TODO-05 | 最近缓存的 Redis 重启、持续故障、并发恢复、浏览器滚动及缓存消费组日志过期仍待验证；整体 Redis 容量与负载仍未测量 |
| TODO-06 | 原弹幕实时组在 Redis 处理进度大于零、Kafka 尚无首次提交位置时会 BLOCKED，强制结束隔离进程后已复现；需另行设计领先区间去重核验，本轮不改变恢复规则 |
| TODO-07 | 点赞重建期限耗尽可能残留未启用投影版本；有效版本不受影响，过期版本清理与长时退出尾延迟待后续维护和测量 |
| TODO-08 | 本机 Kafka 4.0.0 协调器记录负耗时，曾导致消费位移提交失败。已记录后台写库停顿、点赞准入暂停及原编号补发结果，仍需在独立时钟环境确认触发条件及复现概率。[故障时间线与对照](verification/reports/monolith-interaction-ladder.md#首次持久化停顿的时间线) |

## 下一步

原开发库上次核对为 V8，运行当前版本前按 [运行说明](deployment.md) 核对并处理迁移版本。下一步按 [开发计划](development-plan.md) 核对弹幕首次提交恢复边界与最近缓存故障验证；连接容量和热门房间广播以实际测量为依据。
