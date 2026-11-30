package httpserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
)

// successResponse 定义成功响应的数据载荷与本次请求的追踪编号。
type successResponse struct {
	Data    any    `json:"data"`
	TraceID string `json:"trace_id"`
}

// errorDetail 定义错误码、可读提示与能否重试的接口字段。
type errorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// errorResponse 将错误详情与本次请求的追踪编号放进统一响应。
type errorResponse struct {
	Error   errorDetail `json:"error"`
	TraceID string      `json:"trace_id"`
}

// traceID 从当前 Hertz 请求上下文取回已生成的追踪编号。
func traceID(c *app.RequestContext) string {
	value, _ := c.Get("trace_id")
	id, _ := value.(string)
	return id
}

// writeData 使用给定状态码输出业务数据和当前请求的追踪编号。
func writeData(c *app.RequestContext, status int, data any) {
	c.JSON(status, successResponse{Data: data, TraceID: traceID(c)})
}

// writeAPIError 输出统一 JSON 错误并终止本次请求的后续处理。
func writeAPIError(c *app.RequestContext, status int, code, message string, retryable bool) {
	response := errorResponse{
		Error:   errorDetail{Code: code, Message: message, Retryable: retryable},
		TraceID: traceID(c),
	}
	c.AbortWithStatusJSON(status, response)
}

// businessRequest 生成请求追踪编号、禁止响应缓存，并为后续业务设置处理期限。
func (s *Server) businessRequest(ctx context.Context, c *app.RequestContext) {
	c.Header("Cache-Control", "no-store")
	var random [16]byte
	_, err := rand.Read(random[:])
	if err != nil {
		writeAPIError(c, 500, "INTERNAL_ERROR", "服务暂时无法处理请求", false)
		return
	}
	id := hex.EncodeToString(random[:])
	c.Set("trace_id", id)
	c.Header("X-Trace-ID", id)
	if s.state.Load() == stateStopping {
		writeAPIError(c, 503, "DEPENDENCY_UNAVAILABLE", "服务正在关闭，请稍后重试", true)
		return
	}
	// 业务数据库查询受本次请求的预算控制；不启动脱离请求的后台任务。
	requestCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	c.Next(requestCtx)
}

// ResponseDeadline 直接设置标准网络连接的写截止时间，覆盖 Handler 返回后的实际 Flush。
// 业务仍有独立的三秒预算；普通响应最多再写一秒。升级时 Gorilla 会清除 HTTP 期限。
func ResponseDeadline(ctx context.Context, c *app.RequestContext) {
	limit := time.Now().Add(4 * time.Second)
	if err := c.GetConn().SetWriteDeadline(limit); err != nil {
		c.Abort()
		return
	}
	c.Next(ctx)
	writeUntil := time.Now().Add(time.Second)
	if limit.Before(writeUntil) {
		writeUntil = limit
	}
	// WebSocket 接入 Handler 返回时 Socket 已关闭，重设失败不再延长或重复清理连接。
	_ = c.GetConn().SetWriteDeadline(writeUntil)
}
