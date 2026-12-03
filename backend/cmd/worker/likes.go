package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/prometheus/client_golang/prometheus"
)

// consumeLikes 逐条持久化点赞，恢复检查阻断时只停本组。
// 退出时将仍需关闭的消费组交还给 run，使用同一份进程退出预算。
func consumeLikes(ctx context.Context, cfg config.Likes, repository *likes.PersistenceRepository, groupState *prometheus.GaugeVec) *likes.ConsumerGroup {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 15*time.Second)
		group, err := likes.OpenConsumerGroup(check, cfg.Brokers, "live-persistence", cfg.PersistenceConsumers, repository.ValidatePersistenceStartup)
		cancel()
		if err == nil {
			groupState.WithLabelValues("live-persistence").Set(1)
			slog.Info("persistence_consumer_running", "group", "live-persistence", "state", "RUNNING")
			err = group.Run(ctx, repository.PersistLike)
			if ctx.Err() != nil {
				return group
			}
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
