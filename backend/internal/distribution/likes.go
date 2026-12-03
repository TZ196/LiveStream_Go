package distribution

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/realtime"
)

// Likes 在 API 内维护点赞实时消费组。发布准入及投影快照与同一个 RoomHub 协作。
type Likes struct {
	Hub      *realtime.Manager
	Recovery *likes.Recovery
	Producer *likes.Producer
	Logger   *slog.Logger
}

// Run 串行管理检查、必要的重建和消费，不运行多个恢复任务。
func (d *Likes) Run(ctx context.Context, cfg config.Likes) *likes.ConsumerGroup {
	for ctx.Err() == nil {
		if err := d.pause(ctx, "CHECKING"); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			d.Logger.Error("likes_pause_timeout", "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		projection, initializer, err := d.prepareProjection(ctx)
		if err == nil {
			startup, finish := context.WithTimeout(ctx, 10*time.Second)
			var consumer *likes.ConsumerGroup
			consumer, err = likes.OpenConsumerGroup(startup, cfg.Brokers, "live-realtime", cfg.RealtimeConsumers, initializer.ValidateProjectionStartup)
			finish()
			if err == nil {
				if resumeErr := d.Producer.Resume(); resumeErr != nil {
					closing, done := context.WithTimeout(ctx, 5*time.Second)
					closeErr := consumer.CloseContext(closing)
					done()
					if ctx.Err() != nil {
						return consumer
					}
					if closeErr != nil {
						d.Logger.Error("likes_consumer_close_failed", "error", closeErr)
					}
					d.Logger.Error("likes_producer_resume_failed", "error", resumeErr)
					continue
				}
				d.Hub.UseProjection(projection, initializer)
				d.Logger.Info("likes_ready", "epoch", projection.Epoch())
				err = d.consumeWhileHealthy(ctx, consumer, initializer, projection)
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
		if pauseErr := d.pause(ctx, state); pauseErr != nil {
			d.Logger.Error("likes_pause_timeout", "state", state, "error", pauseErr)
		}
		d.Logger.Error("likes_paused", "state", state, "error", err)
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

// prepareProjection 在开放发布前排空真实发送，再核对投影；完整性检查要求重建时再次建立屏障。
func (d *Likes) prepareProjection(ctx context.Context) (*likes.ProjectionRepository, *likes.ProjectionInitializer, error) {
	check, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := d.Producer.Drain(check)
	var projection *likes.ProjectionRepository
	var initializer *likes.ProjectionInitializer
	if err == nil {
		projection, initializer, err = d.Recovery.Check(check)
	}
	cancel()
	if !errors.Is(err, likes.ErrProjectionRecovery) {
		return projection, initializer, err
	}

	rebuild, finish := context.WithTimeout(ctx, 2*time.Minute)
	defer finish()
	if err := d.pause(rebuild, "RECOVERING"); err != nil {
		return nil, nil, err
	}
	if err := d.Producer.Drain(rebuild); err != nil {
		return nil, nil, err
	}
	projection, initializer, err = d.Recovery.Rebuild(rebuild)
	if err == nil {
		d.Logger.Info("likes_projection_rebuilt", "epoch", projection.Epoch())
	}
	return projection, initializer, err
}

// consumeWhileHealthy 也检测无新事件时的 Redis 重启；计数 Lua 会原子拒绝旧实例编号。
func (d *Likes) consumeWhileHealthy(ctx context.Context, consumer *likes.ConsumerGroup, initializer *likes.ProjectionInitializer, projection *likes.ProjectionRepository) error {
	consuming, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	// 单独运行消费循环，让外层同时检测 Redis 换代和生产者故障。
	go func() {
		// 消费者逐条调用该回调，完成初始化、投影及内存快照同步。
		result <- consumer.Run(consuming, func(recordCtx context.Context, record likes.ConsumedLike) error {
			return d.deliver(recordCtx, record, initializer, projection)
		})
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			d.pause(ctx, "RECOVERING")
			cancel()
			<-result
			return ctx.Err()
		case <-ticker.C:
			check, finish := context.WithTimeout(ctx, time.Second)
			err := projection.CheckInstance(check)
			if err == nil {
				err = d.Producer.Ping(check)
			}
			finish()
			if err == nil && !d.Hub.Available() {
				err = likes.ErrProjectionRecovery
			}
			if err != nil {
				d.pause(ctx, "RECOVERING")
				cancel()
				<-result
				return err
			}
		}
	}
}

// deliver 按记录完成投影初始化、原子计数和内存同步，返回成功后消费循环才提交位移。
func (d *Likes) deliver(ctx context.Context, record likes.ConsumedLike, initializer *likes.ProjectionInitializer, projection *likes.ProjectionRepository) error {
	count, err := initializer.ShouldProject(ctx, record)
	if err != nil || !count {
		return err
	}
	if err := initializer.Ensure(ctx, record.Event); err != nil {
		return err
	}
	result, err := projection.ApplyLike(ctx, record)
	// 此刻固定 Redis 结果与结束时间，将指标登记留到内存同步之后。
	defer d.Hub.ObserveProjection(record, result.Duplicate, err, time.Now())
	if err != nil {
		return err
	}
	// 重放时即使 Redis 已经计过数，也要同步本场快照。上次可能恰好在这两步之间退出。
	return d.Hub.QueueLikeUpdate(ctx, record.Event, result)
}

// pause 给一次暂停屏障有限预算；失败后保持不可用，不能将未完成等待当作恢复条件。
func (d *Likes) pause(ctx context.Context, state string) error {
	pause, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return d.Hub.Pause(pause, state)
}
