---
name: frontend-development
description: 修改 Vue 直播页、认证状态、互动展示、HTTP 调用或浏览器重连与清理逻辑时使用。
---

# 保持页面与实时状态一致

1. 从[房间页面](../../../frontend/src/pages/RoomDetailPage.vue)核对组件、[登录状态](../../../frontend/src/session.ts)、[HTTP 封装](../../../frontend/src/api/http.ts)与[共享连接](../../../frontend/src/realtime.ts)。区分页面可见状态、连接状态和某场次的业务数据。
2. Vue 采用 Composition API。请求和帧解析放在对应封装。核对字符串 ID、缺失值和真实的零，不能把人数未知显示成零。旧场次、旧连接的异步回调不能覆盖当前页。
3. [点赞](../../../frontend/src/likes.ts)按批次保留原次数和请求号。[弹幕](../../../frontend/src/danmaku.ts)区分拒绝与未知，合并实时推送和最近历史时按事件去重。禁止因超时换号重发或自动夺回被替换的连接。
4. 检查离房、卸载、登出、快速切房和重开。取消重连、计时器和监听器，确认页面只保留一条共享连接。前端环境变量只放浏览器可见配置。

**验收** 在 frontend 依据 [package.json](../../../frontend/package.json) 核对 Node 和锁文件，运行 `npm run type-check`、`npm run build`。存在匹配用例时运行 `npm test`。交互改动用实际浏览器核对桌面和窄屏，记录断网恢复或双窗口结果，区分夹具与真实服务。
