package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/TZ196/LiveStream_Go/backend/internal/distribution"
	"github.com/TZ196/LiveStream_Go/backend/internal/httpserver"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"gorm.io/gorm"
)

// startDanmaku 失败只关闭弹幕准入；已接受事件的广播、持久化与审核器分别运行。
func startDanmaku(parent context.Context, db *gorm.DB, rooms *room.Service, users *user.Repository, manager *realtime.Manager, api *httpserver.Server, logger *slog.Logger) func(context.Context) error {
	cfg, err := config.LoadDanmaku()
	if err != nil {
		logger.Error("danmaku_config_invalid", "error", err)
		// 弹幕配置错误时返回空清理回调，供主入口按同一种方式收尾。
		return func(context.Context) error { return nil }
	}
	if !cfg.Enabled {
		// 弹幕关闭时无需释放业务资源，仍返回可调用的清理函数。
		return func(context.Context) error { return nil }
	}
	moderator, err := danmaku.LoadModerator(cfg.WordsPath)
	if err != nil {
		logger.Error("danmaku_words_unavailable", "error", err)
	}
	producer, err := danmaku.NewProducer(cfg.Brokers)
	if err != nil {
		logger.Error("danmaku_producer_unavailable", "error", err)
		// 生产者建立失败时返回空清理回调，避免主入口重复判断初始化结果。
		return func(context.Context) error { return nil }
	}
	client := database.NewRedisClient(cfg.RedisAddr)
	repository := danmaku.NewRepository(db)
	recent := danmaku.NewRecentStore(client)
	service := danmaku.NewService(danmaku.NewRequestStore(client), repository, moderator, producer, rooms, users)
	manager.EnableDanmaku(service)
	api.EnableDanmakuHistory(repository)
	ctx, cancel := context.WithCancel(parent)
	recovery := danmaku.NewRecentRecovery(ctx, recent, repository, cfg.Brokers)
	api.EnableDanmakuRecent(recent, recovery)
	var workers sync.WaitGroup
	var running atomic.Int32
	running.Store(3)
	var realtimeLeftover, cacheLeftover *danmaku.ConsumerGroup
	workers.Add(3)
	// 三个任务分别更新提交健康状态、分发给本场观众、填充最近缓存。
	go func() {
		defer workers.Done()
		defer running.Add(-1)
		monitorDanmakuDependencies(ctx, service, producer, logger)
	}()
	delivery := distribution.Danmaku{Hub: manager, Service: service, Logger: logger}
	go func() {
		defer workers.Done()
		defer running.Add(-1)
		realtimeLeftover = delivery.Run(ctx, cfg)
	}()
	go func() {
		defer workers.Done()
		defer running.Add(-1)
		cacheLeftover = recent.Consume(ctx, cfg.Brokers, cfg.RealtimeConsumers, service.Metrics, logger)
	}()
	// 主入口关闭时先取消后台任务并等待，再依次释放恢复器与中间件客户端。
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	return func(shutdown context.Context) error {
		service.SetHealthy(false)
		producer.StopProducing()
		cancel()
		select {
		case <-done:
		case <-shutdown.Done():
			return fmt.Errorf("danmaku background=%d pending=%d: %w", running.Load(), producer.Pending(), shutdown.Err())
		}
		if realtimeLeftover != nil {
			if err := realtimeLeftover.CloseContext(shutdown); err != nil {
				return err
			}
		}
		if cacheLeftover != nil {
			if err := cacheLeftover.CloseContext(shutdown); err != nil {
				return err
			}
		}
		if err := recovery.CloseContext(shutdown); err != nil {
			return err
		}
		if err := producer.Drain(shutdown); err != nil {
			return fmt.Errorf("danmaku drain pending=%d: %w", producer.Pending(), err)
		}
		if err := producer.CloseContext(shutdown); err != nil {
			return err
		}
		if err := shutdown.Err(); err != nil {
			return err
		}
		return client.Close()
	}
}

// monitorDanmakuDependencies 周期核对请求账本及历史依据，取消时关闭新弹幕准入。
func monitorDanmakuDependencies(ctx context.Context, service *danmaku.Service, producer *danmaku.Producer, logger *slog.Logger) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		check, done := context.WithTimeout(ctx, 3*time.Second)
		history, err := service.Repository.HasHistory(check)
		if err == nil {
			var logs bool
			logs, err = producer.HasEvents(check)
			history = history || logs
		}
		if err == nil {
			err = service.Store.Check(check, history)
		}
		done()
		service.SetHealthy(err == nil)
		if err != nil && ctx.Err() == nil {
			logger.Warn("danmaku_dependencies_unavailable", "error", err)
		}
		select {
		case <-ctx.Done():
			service.SetHealthy(false)
			return
		case <-ticker.C:
		}
	}
}
