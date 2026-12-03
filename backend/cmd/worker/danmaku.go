package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
)

// consumeDanmaku 逐条持久化弹幕，永久异常交给本组的隔离事务。
// 退出时将仍需关闭的消费组交还给 run，使用同一份进程退出预算。
func consumeDanmaku(ctx context.Context, cfg config.Danmaku, repository *danmaku.Repository, metrics *danmaku.Metrics) *danmaku.ConsumerGroup {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 15*time.Second)
		group, err := danmaku.OpenConsumerGroup(check, cfg.Brokers, danmaku.PersistenceGroup, cfg.PersistenceConsumers, repository.ValidateCheckpoint)
		cancel()
		if err == nil {
			slog.Info("persistence_consumer_running", "group", danmaku.PersistenceGroup, "state", "RUNNING")
			// 正常记录先写入 MySQL，再记录从生产至持久化的延迟。
			err = group.RunObserved(ctx, func(ctx context.Context, record danmaku.Record) error {
				err := repository.Persist(ctx, record)
				if err == nil && !record.ProducedAt.IsZero() && time.Now().After(record.ProducedAt) {
					metrics.Persist.Observe(time.Since(record.ProducedAt).Seconds())
				}
				return err
			}, repository.Quarantine, metrics)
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
