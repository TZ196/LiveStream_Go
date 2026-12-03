package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
	"gorm.io/gorm"
)

// startLikes 只组装点赞依赖并启动检查/恢复，共享连接由 API main 管理。
func startLikes(parent context.Context, db *gorm.DB, manager *realtime.Manager, logger *slog.Logger) (func(context.Context) error, error) {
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
	manager.ConfigureLikes(producer, initial, likes.NewProjectionInitializer(db, initial))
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
	go func() {
		defer wait.Done()
		defer running.Add(-1)
		leftover = runRealtimeConsumer(ctx, cfg, recovery, producer, manager, logger)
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

// runRealtimeConsumer 串行管理检查、必要的重建和消费，不运行多个恢复任务。
func runRealtimeConsumer(ctx context.Context, cfg config.Likes, recovery *likes.Recovery, producer *likes.Producer, manager *realtime.Manager, logger *slog.Logger) *likes.ConsumerGroup {
	for ctx.Err() == nil {
		if err := pauseLikes(ctx, manager, "CHECKING"); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			logger.Error("likes_pause_timeout", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		check, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := producer.Drain(check)
		var projection *likes.ProjectionRepository
		var initializer *likes.ProjectionInitializer
		if err == nil {
			projection, initializer, err = recovery.Check(check)
		}
		cancel()
		if errors.Is(err, likes.ErrProjectionRecovery) {
			rebuild, finish := context.WithTimeout(ctx, 2*time.Minute)
			err = pauseLikes(rebuild, manager, "RECOVERING")
			if err == nil {
				err = producer.Drain(rebuild)
			}
			if err == nil {
				projection, initializer, err = recovery.Rebuild(rebuild)
			}
			finish()
			if err == nil {
				logger.Info("likes_projection_rebuilt", "epoch", projection.Epoch())
			}
		}
		if err == nil {
			startup, finish := context.WithTimeout(ctx, 10*time.Second)
			var consumer *likes.ConsumerGroup
			consumer, err = likes.OpenConsumerGroup(startup, cfg.Brokers, "live-realtime", cfg.RealtimeConsumers, initializer.ValidateProjectionStartup)
			finish()
			if err == nil {
				if resumeErr := producer.Resume(); resumeErr != nil {
					closing, done := context.WithTimeout(ctx, 5*time.Second)
					closeErr := consumer.CloseContext(closing)
					done()
					if ctx.Err() != nil {
						return consumer
					}
					if closeErr != nil {
						logger.Error("likes_consumer_close_failed", "error", closeErr)
					}
					logger.Error("likes_producer_resume_failed", "error", resumeErr)
					continue
				}
				manager.UseProjection(projection, initializer)
				logger.Info("likes_ready", "epoch", projection.Epoch())
				err = consumeWhileHealthy(ctx, consumer, initializer, projection, producer, manager)
				if ctx.Err() != nil {
					return consumer
				}
				closing, done := context.WithTimeout(ctx, 5*time.Second)
				err = errors.Join(err, consumer.CloseContext(closing))
				done()
				if ctx.Err() != nil {
					return consumer
				}
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		state := "RECOVERING"
		if errors.Is(err, likes.ErrRecoveryBlocked) {
			state = "BLOCKED"
		}
		if pauseErr := pauseLikes(ctx, manager, state); pauseErr != nil {
			logger.Error("likes_pause_timeout", "state", state, "error", pauseErr)
		}
		logger.Error("likes_paused", "state", state, "error", err)
		// 非法事件不能靠反复重开消费组跳过，修复后重新启动 API 再检查。
		if errors.Is(err, likes.ErrRecoveryBlocked) {
			<-ctx.Done()
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}

// consumeWhileHealthy 也检测无新事件时的 Redis 重启；计数 Lua 会原子拒绝旧实例编号。
func consumeWhileHealthy(ctx context.Context, consumer *likes.ConsumerGroup, initializer *likes.ProjectionInitializer, projection *likes.ProjectionRepository, producer *likes.Producer, manager *realtime.Manager) error {
	consuming, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	// 单独运行消费循环，让外层同时检测 Redis 换代和生产者故障。
	go func() {
		// 消费者逐条调用该回调，完成初始化、投影及内存快照同步。
		result <- consumer.Run(consuming, func(recordCtx context.Context, record likes.ConsumedLike) error {
			return processLike(recordCtx, record, initializer, projection, manager)
		})
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			pauseLikes(ctx, manager, "RECOVERING")
			cancel()
			<-result
			return ctx.Err()
		case <-ticker.C:
			check, finish := context.WithTimeout(ctx, time.Second)
			err := projection.CheckInstance(check)
			if err == nil {
				err = producer.Ping(check)
			}
			finish()
			if err == nil && !manager.Available() {
				err = likes.ErrProjectionRecovery
			}
			if err != nil {
				pauseLikes(ctx, manager, "RECOVERING")
				cancel()
				<-result
				return err
			}
		}
	}
}

// processLike 按记录完成投影初始化、原子计数和内存同步，返回成功后消费循环才提交位移。
func processLike(ctx context.Context, record likes.ConsumedLike, initializer *likes.ProjectionInitializer, projection *likes.ProjectionRepository, manager *realtime.Manager) error {
	count, err := initializer.ShouldProject(ctx, record)
	if err != nil || !count {
		return err
	}
	if err := initializer.Ensure(ctx, record.Event); err != nil {
		return err
	}
	result, err := projection.ApplyLike(ctx, record)
	// 此刻固定 Redis 结果与结束时间，将指标登记留到内存同步之后。
	defer manager.ObserveProjection(record, result.Duplicate, err, time.Now())
	if err != nil {
		return err
	}
	// 重放时即使 Redis 已经计过数，也要同步本场快照。上次可能恰好在这两步之间退出。
	return manager.QueueLikeUpdate(ctx, record.Event, result)
}

// pauseLikes 给一次暂停屏障有限预算；失败后保持不可用，不能将未完成等待当作恢复条件。
func pauseLikes(ctx context.Context, manager *realtime.Manager, state string) error {
	pause, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return manager.Pause(pause, state)
}
