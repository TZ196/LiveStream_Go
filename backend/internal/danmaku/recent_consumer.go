package danmaku

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Consume 运行独立的最近缓存组，只更新本场缓存。退出时把仍需关闭的组交给 API。
func (store *RecentStore) Consume(ctx context.Context, brokers []string, members int, metrics *Metrics, logger *slog.Logger) *ConsumerGroup {
	for ctx.Err() == nil {
		check, done := context.WithTimeout(ctx, 15*time.Second)
		// 最近缓存允许按其保留窗口重建，建组校验回调在这里直接放行。
		group, err := OpenConsumerGroup(check, brokers, RecentCacheGroup, members, func(context.Context, string, map[int32]int64) error { return nil })
		done()
		if err == nil {
			// 每条记录由此回调更新缓存，已确定的同编号内容冲突记录日志后跳过。
			err = group.RunObserved(ctx, func(ctx context.Context, record Record) error {
				err := store.Add(ctx, record)
				if errors.Is(err, ErrRecentConflict) {
					logger.Warn("danmaku_recent_conflict", "event_id", record.Event.EventID, "partition", record.Partition, "offset", record.NextOffset-1)
					return nil
				}
				return err
			}, func(_ context.Context, failed FailedRecord) error {
				// 缓存组的坏消息回调记录来源位置，后续可从持久化明细重新回填缓存。
				logger.Warn("danmaku_recent_invalid", "partition", failed.Raw.Partition, "offset", failed.Raw.Offset)
				return nil
			}, metrics)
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
		logger.Error("danmaku_recent_paused", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}
