package httpserver

import (
	"context"
	"github.com/cloudwego/hertz/pkg/app"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"
)

// accessLog 在接口处理完成后记录状态码和服务端处理耗时。
func (s *Server) accessLog(ctx context.Context, c *app.RequestContext) {
	start := time.Now()
	// 先执行后续处理，返回后才能取得最终响应状态。
	c.Next(ctx)

	// 只记录注册的路由模板，避免把原始路径、票据或请求内容写入日志。
	route := c.FullPath()
	if route == "" {
		route = "unmatched"
	}

	status := c.Response.StatusCode()
	level := slog.LevelInfo
	if status >= 500 {
		level = slog.LevelError
	} else if status >= 400 {
		level = slog.LevelWarn
	}

	method := string(c.Method())
	duration := time.Since(start)
	durationMS := float64(duration.Microseconds()) / 1000
	s.logger.Log(ctx, level, "http_request",
		"trace_id", traceID(c),
		"method", method,
		"route", route,
		"status", status,
		"duration_ms", durationMS,
	)
}

// 每个整分钟窗口内，同一来源 IP 的注册和登录合计最多 10 次。
// IP 记录也设上限；窗口切换时替换整张表，无需常驻清理 goroutine。
type authLimiter struct {
	mu     sync.Mutex
	window int64
	counts map[string]int
}

// 最近弹幕查询按登录用户限制，固定窗口和用户数上限避免限流器无限增长。
// 这是单 API 进程保护阈值，不代表分布式限流或实测容量。
type recentQueryLimiter struct {
	mu     sync.Mutex
	window int64
	counts map[uint64]int
}

// allow 在本机整分钟窗口内登记用户查询次数，超限时返回剩余等待秒数。
func (l *recentQueryLimiter) allow(userID uint64) (bool, int) {
	now := time.Now().Unix()
	l.mu.Lock()
	defer l.mu.Unlock()
	window := now / 60
	if l.window != window {
		l.window = window
		l.counts = make(map[uint64]int)
	}
	count, exists := l.counts[userID]
	if count >= 120 || (!exists && len(l.counts) >= 10000) {
		return false, int(60 - now%60)
	}
	l.counts[userID] = count + 1
	return true, 0
}

// allow 在本机整分钟窗口内累计来源 IP 的注册登录次数，并限制记录总量。
func (l *authLimiter) allow(ip string) (bool, int) {
	now := time.Now().Unix()
	l.mu.Lock()
	defer l.mu.Unlock()
	window := now / 60
	if l.window != window {
		l.window = window
		l.counts = make(map[string]int)
	}
	count, exists := l.counts[ip]
	if count >= 10 || (!exists && len(l.counts) >= 10000) {
		return false, int(60 - now%60)
	}
	l.counts[ip] = count + 1
	return true, 0
}

// limitAuth 提取 TCP 对端 IP 执行账号入口限频，允许时继续处理请求。
func (s *Server) limitAuth(ctx context.Context, c *app.RequestContext) {
	// 当前没有可信代理配置，只取 TCP 对端地址，不信任客户端伪造的转发头。
	ip, _, err := net.SplitHostPort(c.RemoteAddr().String())
	if err != nil {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "无法识别请求来源", false)
		return
	}
	allowed, retryAfter := s.limit.allow(ip)
	if !allowed {
		c.Header("Retry-After", strconv.Itoa(retryAfter))
		writeAPIError(c, 429, "RATE_LIMITED", "登录或注册尝试较多，请稍后再试", true)
		return
	}
	c.Next(ctx)
}
