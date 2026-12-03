package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/TZ196/LiveStream_Go/backend/internal/distribution"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"gorm.io/gorm"
)

// startLikes 只组装点赞依赖并启动检查/恢复，共享连接由 API main 管理。
func startLikes(parent context.Context, db *gorm.DB, rooms *room.Service, manager *realtime.Manager, logger *slog.Logger) (func(context.Context) error, error) {
	cfg, err := config.LoadLikes()
	if err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		// 点赞关闭时返回空清理回调，供主入口统一执行退出流程。
		return func(context.Context) error { return nil }, nil
	}
	producer, err := likes.NewProducer(cfg.Brokers)
	if err != nil {
		return nil, err
	}
	redisClient := database.NewRedisClient(cfg.RedisAddr)
	initial, err := likes.NewProjectionRepository(redisClient, cfg.ProjectionEpoch)
	if err != nil {
		producer.Close()
		_ = redisClient.Close()
		return nil, err
	}
	submission := likes.NewService(rooms, producer)
	initializer := likes.NewProjectionInitializer(db, initial)
	manager.ConfigureLikes(submission, initial, initializer)
	recovery := likes.NewRecovery(db, redisClient, cfg.Brokers, cfg.ProjectionEpoch)
	ctx, stop := context.WithCancel(parent)
	var wait sync.WaitGroup
	var running atomic.Int32
	running.Store(3)
	var leftover *likes.ConsumerGroup
	wait.Add(3)
	// 榜单合并推送在独立循环运行，退出时归还后台等待计数。
	go func() { defer wait.Done(); defer running.Add(-1); manager.RunLeaderboard(ctx) }()
	// 总数合并推送在独立循环运行，退出时归还后台等待计数。
	go func() { defer wait.Done(); defer running.Add(-1); manager.RunLikeUpdates(ctx) }()
	// 检查、恢复和实时消费由该后台循环串行管理。
	delivery := distribution.Likes{Hub: manager, Recovery: recovery, Producer: producer, Logger: logger}
	go func() {
		defer wait.Done()
		defer running.Add(-1)
		leftover = delivery.Run(ctx, cfg)
	}()
	// 观察通道只创建一次；超时返回不释放仍被真实任务使用的依赖。
	done := make(chan struct{})
	go func() { wait.Wait(); close(done) }()
	return func(shutdown context.Context) error {
		producer.StopProducing()
		stop()
		select {
		case <-done:
		case <-shutdown.Done():
			return fmt.Errorf("likes background=%d pending=%d: %w", running.Load(), producer.Pending(), shutdown.Err())
		}
		if leftover != nil {
			if err := leftover.CloseContext(shutdown); err != nil {
				return err
			}
		}
		if err := producer.Drain(shutdown); err != nil {
			return fmt.Errorf("likes drain pending=%d: %w", producer.Pending(), err)
		}
		if err := producer.CloseContext(shutdown); err != nil {
			return err
		}
		if err := shutdown.Err(); err != nil {
			return err
		}
		return redisClient.Close()
	}, nil
}
