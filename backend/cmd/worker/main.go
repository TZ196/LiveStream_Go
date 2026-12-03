package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/logging"
)

// main 启动事件持久化进程，记录无法继续运行的初始化错误。
func main() {
	logger := logging.New(os.Stdout, slog.LevelInfo).With("service", "worker")
	if err := run(); err != nil {
		logger.Error("worker_failed", "error", err)
		os.Exit(1)
	}
}

// run 只组装共享连接池和两条独立持久化循环，业务失败不能取消整个进程。
func run() error {
	cfg, err := config.LoadMySQL()
	if err != nil {
		return err
	}
	cfg.ShutdownTimeout, err = config.LoadShutdownTimeout()
	if err != nil {
		return err
	}
	batchConfig, err := config.LoadWorkerBatch()
	if err != nil {
		return err
	}
	likeConfig, err := config.LoadLikes()
	if err != nil {
		return err
	}
	danmakuConfig, err := config.LoadDanmaku()
	if err != nil {
		return err
	}
	if !likeConfig.Enabled && !danmakuConfig.Enabled {
		return errors.New("请启用点赞或弹幕持久化")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// 停止拉取后允许当前批次收尾；进程总退出期限到达时再取消实际处理。
	processing, stopProcessing := context.WithCancel(context.WithoutCancel(ctx))
	defer stopProcessing()
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, err := database.Open(startup, cfg)
	if err != nil {
		return err
	}
	if err := database.CheckSchema(startup, db); err != nil {
		return errors.Join(err, database.Close(db))
	}
	metrics := danmaku.NewMetrics()
	stopMetrics := startWorkerMetrics(metrics)
	var workers sync.WaitGroup
	var running atomic.Int32
	var likeLeftover *likes.ConsumerGroup
	var danmakuLeftover *danmaku.ConsumerGroup
	var activeLikes atomic.Pointer[likes.ConsumerGroup]
	var activeDanmaku atomic.Pointer[danmaku.ConsumerGroup]
	if likeConfig.Enabled {
		repository := likes.NewPersistenceRepository(db)
		workers.Add(1)
		running.Add(1)
		// 点赞持久化组独立运行与重试，结束时通知 Worker 等待者。
		go func() {
			defer workers.Done()
			defer running.Add(-1)
			likeLeftover = consumeLikes(ctx, processing, likeConfig, batchConfig, repository, metrics.Consumer, &activeLikes)
		}()
	}
	if danmakuConfig.Enabled {
		repository := danmaku.NewRepository(db)
		workers.Add(1)
		running.Add(1)
		// 弹幕持久化组独立运行与隔离异常，结束时通知 Worker 等待者。
		go func() {
			defer workers.Done()
			defer running.Add(-1)
			danmakuLeftover = consumeDanmaku(ctx, processing, danmakuConfig, batchConfig, repository, metrics, &activeDanmaku)
		}()
	}
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	<-ctx.Done()
	shutdown, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancelShutdown()
	// 与指标关闭、任务观察、离组共用同一截止时间，不为每条消息重开十秒。
	stopAtDeadline := context.AfterFunc(shutdown, stopProcessing)
	defer stopAtDeadline()
	completed := []string{}
	var cleanupErr error
	if err := stopMetrics(shutdown); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else {
		completed = append(completed, "metrics")
	}
	select {
	case <-done:
		completed = append(completed, "persistence")
	case <-shutdown.Done():
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("worker tasks=%d: %w", running.Load(), shutdown.Err()))
	}
	// 只有所有事务任务真实结束后，才允许关闭组和共享数据库连接池。
	if cleanupErr == nil && likeLeftover != nil {
		cleanupErr = errors.Join(cleanupErr, likeLeftover.CloseContext(shutdown))
	}
	if cleanupErr == nil && danmakuLeftover != nil {
		cleanupErr = errors.Join(cleanupErr, danmakuLeftover.CloseContext(shutdown))
	}
	if cleanupErr != nil {
		var pendingLikes, pendingDanmaku int64
		if group := activeLikes.Load(); group != nil {
			pendingLikes = group.PendingRecords()
		}
		if group := activeDanmaku.Load(); group != nil {
			pendingDanmaku = group.PendingRecords()
		}
		slog.Error("shutdown_incomplete", "completed", completed, "remaining_tasks", running.Load(),
			"pending_likes", pendingLikes, "pending_danmaku", pendingDanmaku, "shared_dependencies_retained", true, "error", cleanupErr)
		return cleanupErr
	}
	if err := database.Close(db); err != nil {
		return err
	}
	slog.Info("worker_stopped", "completed", completed)
	return nil
}
