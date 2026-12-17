---
name: redis-design
description: 设计或排查 Redis 键、Lua 原子性、点赞投影、弹幕限流与最近缓存、连接归属租约时使用。
---

# 从键丢失后的行为设计 Redis 操作

1. 按[数据设计](../../../docs/design/database.md)列出读写方、键组成、类型、值域、最大基数、过期依据、实例或 Topic 代次和丢失后果。房间限流跨开播场次，最近弹幕按场次，连接租约按账号。禁止把所有键统一按场次重置。
2. 只读相关脚本。查[点赞投影](../../../backend/internal/likes/lua/project_like.lua)时核对去重、计数、榜单和进度。查[弹幕登记](../../../backend/internal/danmaku/lua/begin_request.lua)时核对指纹、执行权与限额。查[归属释放](../../../backend/internal/realtime/lua/release_owner.lua)时核对 owner。
3. 先验证类型、范围和身份，再执行关联写入。脚本报错无法保证回滚。核对 Lua 数值精度、过期边界、重放及网络超时后的未知结果。评估热键和每次扫描上限，禁止全库遍历或分两步去重加计数。
4. 区分可重建缓存与必须保护的投影。最近缓存查[恢复锁与检查点](../../../backend/internal/danmaku/recent_recovery.go)，验证并发预热和临时键切换。已初始化点赞投影缺失按[恢复规则](../../../docs/design/reliability.md)保护，禁止当成新场清零续跑。

**验收** 在隔离 Redis 上核对正常、同号同内容、同号冲突、并发和过期。按影响模拟超时、重启、部分键缺失。记录前后值、TTL、消费进度和恢复条件，禁止操作开发者现有数据卷。
