---
name: api-design
description: 新增或审查 Hertz HTTP 路由、鉴权、校验、分页、响应和错误码，或排查前后端契约偏差时使用。
---

# 核对 HTTP 契约与实际注册

1. 对照 [HTTP 设计](../../../docs/design/api-spec.md) 与[基础路由](../../../backend/internal/httpserver/server.go)，另查[实时路由](../../../backend/internal/httpserver/realtime.go)与[弹幕路由](../../../backend/internal/httpserver/danmaku.go)。先确认启用条件，区分未注册、未就绪、未授权和业务拒绝。
2. 列出现有与拟变更的方法、路径、鉴权、参数、响应和兼容影响。核对前端 [api](../../../frontend/src/api) 的调用点。公共契约变化取得明确确认再实现，并同步设计和验收。
3. 用 Hertz 中间件处理通用鉴权与限流。Handler 校验格式和范围，调用业务逻辑，按[现有响应映射](../../../backend/internal/httpserver/response.go)返回错误。房主权限和场次归属从可信身份及业务数据判断，禁止采信客户端自报身份或返回底层错误详情。
4. 分页校验上限、游标与排序键的一致性。写请求说明超时后能否安全重试，例如创建房间丢失响应后先查本人房间。涉及票据时继续查[握手流程](../websocket-design/SKILL.md)。

**验收** 记录实际请求和脱敏响应，覆盖成功、错误输入、无凭据、越权、重复、资源不存在及相关功能开关。核对 HTTP 状态、业务码、字符串 ID 与调用方处理一致。
