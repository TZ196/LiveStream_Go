package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
)

// consumeDanmaku 批量保存有效弹幕、已确认异常和本组检查点。
// 退出时将仍需关闭的消费组交还给 run，使用同一份进程退出预算。
func consumeDanmaku(
	ctx, processing context.Context,
	cfg config.Danmaku,
	batch config.WorkerBatch,
	repository *danmaku.Repository,
	metrics *danmaku.Metrics,
	active *atomic.Pointer[danmaku.ConsumerGroup],
) *danmaku.ConsumerGroup {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 15*time.Second)
		group, err := danmaku.OpenConsumerGroup(check, cfg.Brokers, danmaku.PersistenceGroup, cfg.PersistenceConsumers, repository.ValidateCheckpoint)
		cancel()
		if err == nil {
			active.Store(group)
			slog.Info("persistence_consumer_running", "group", danmaku.PersistenceGroup, "state", "RUNNING")
			err = group.RunObservedBatch(ctx, processing, batch, repository, metrics)
			if ctx.Err() != nil {
				return group
			}
			active.Store(nil)
			closing, done := context.WithTimeout(ctx, 5*time.Second)
			err = errors.Join(err, group.CloseContext(closing))
			done()
			if ctx.Err() != nil {
				return group
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		slog.Error("persistence_consumer_paused", "group", danmaku.PersistenceGroup, "error", err)
		if errors.Is(err, danmaku.ErrBlocked) || errors.Is(err, danmaku.ErrConflict) {
			<-ctx.Done()
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}
