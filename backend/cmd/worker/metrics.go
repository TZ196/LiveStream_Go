package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/httpserver"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// startWorkerMetrics 只开放本地运维指标；不另起业务进程或共享 API 端口。
func startWorkerMetrics(metrics *danmaku.Metrics) func(context.Context) error {
	address := os.Getenv("LIVESTREAM_WORKER_METRICS_ADDR")
	if address == "" {
		address = "127.0.0.1:9091"
	}
	hertz := server.New(server.WithHostPorts(address), server.WithTransport(standard.NewTransporter), server.WithReadTimeout(3*time.Second), server.WithIdleTimeout(5*time.Second))
	hertz.Use(httpserver.ResponseDeadline)
	hertz.GET("/metrics", adaptor.HertzHandler(promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{Timeout: time.Second, MaxRequestsInFlight: 2})))
	done := make(chan struct{})
	// 指标 HTTP 服务在后台监听，结束时关闭信号供退出流程等待收尾。
	go func() {
		defer close(done)
		if err := hertz.Run(); err != nil {
			slog.Warn("worker_metrics_stopped", "error", err)
		}
	}()
	// Worker 指标服务也消耗进程剩余预算，不能独立再申请五秒。
	return func(ctx context.Context) error {
		if err := hertz.Shutdown(ctx); err != nil {
			return err
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
