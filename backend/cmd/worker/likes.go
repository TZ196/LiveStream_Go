package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/prometheus/client_golang/prometheus"
)

// consumeLikes 批量持久化点赞，恢复检查阻断时只停本组。
// 退出时将仍需关闭的消费组交还给 run，使用同一份进程退出预算。
func consumeLikes(
	ctx, processing context.Context,
	cfg config.Likes,
	batch config.WorkerBatch,
	repository *likes.PersistenceRepository,
	groupState *prometheus.GaugeVec,
	active *atomic.Pointer[likes.ConsumerGroup],
) *likes.ConsumerGroup {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 15*time.Second)
		group, err := likes.OpenConsumerGroup(check, cfg.Brokers, "live-persistence", cfg.PersistenceConsumers, repository.ValidatePersistenceStartup)
		cancel()
		if err == nil {
			active.Store(group)
			groupState.WithLabelValues("live-persistence").Set(1)
			slog.Info("persistence_consumer_running", "group", "live-persistence", "state", "RUNNING")
			err = group.RunBatch(ctx, processing, batch, repository)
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
		groupState.WithLabelValues("live-persistence").Set(0)
		if ctx.Err() != nil {
			return nil
		}
		slog.Error("persistence_consumer_paused", "group", "live-persistence", "error", err)
		if errors.Is(err, likes.ErrRecoveryBlocked) {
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
