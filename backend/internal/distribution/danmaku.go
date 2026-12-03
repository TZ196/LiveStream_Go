// Package distribution 在持有房间连接的 API 进程中消费 Kafka 事件并分发给本场观众。
package distribution

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
)

// Danmaku 将实时组的分发、异常隔离和处理位置串在一起。
type Danmaku struct {
	Hub     *realtime.Manager
	Service *danmaku.Service
	Logger  *slog.Logger
}

// Run 在临时故障后重开消费组；永久冲突等待人工处理。进程退出时交还未关闭的组。
func (d *Danmaku) Run(ctx context.Context, cfg config.Danmaku) *danmaku.ConsumerGroup {
	for ctx.Err() == nil {
		check, cancel := context.WithTimeout(ctx, 15*time.Second)
		group, err := danmaku.OpenConsumerGroup(check, cfg.Brokers, danmaku.RealtimeGroup, cfg.RealtimeConsumers, d.Service.Store.ValidateRealtime)
		cancel()
		if err == nil {
			d.Service.SetConsuming(true)
			d.Logger.Info("danmaku_realtime_running")
			err = group.RunObserved(ctx, d.deliver, d.quarantine, d.Service.Metrics)
			if ctx.Err() != nil {
				d.Service.SetConsuming(false)
				return group
			}
			closing, done := context.WithTimeout(ctx, 5*time.Second)
			err = errors.Join(err, group.CloseContext(closing))
			done()
			if ctx.Err() != nil {
				d.Service.SetConsuming(false)
				return group
			}
		}
		d.Service.SetConsuming(false)
		if ctx.Err() != nil {
			return nil
		}
		d.Logger.Error("danmaku_realtime_paused", "error", err)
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

// deliver 在实时组处理一条正常记录时调用。完成本场分发后才推进 Redis 位置。
func (d *Danmaku) deliver(ctx context.Context, record danmaku.Record) error {
	if err := d.Hub.QueueDanmaku(ctx, record); err != nil {
		return err
	}
	return d.Service.Store.MarkRealtime(ctx, record)
}

// quarantine 在消费者判定单条记录永久异常后调用。隔离和位置均成功后才能提交 Kafka。
func (d *Danmaku) quarantine(ctx context.Context, failed danmaku.FailedRecord) error {
	if err := d.Service.Repository.Quarantine(ctx, failed); err != nil {
		return err
	}
	position := danmaku.Record{TopicID: failed.TopicID, Partition: failed.Raw.Partition, NextOffset: failed.Raw.Offset + 1}
	return d.Service.Store.MarkRealtime(ctx, position)
}
