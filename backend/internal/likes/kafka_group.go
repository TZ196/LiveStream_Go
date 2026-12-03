package likes

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	"github.com/twmb/franz-go/pkg/kerr"
)

// ConsumerGroup 在同一进程内持有多个独立 Kafka 成员，各成员只处理分配给自己的分区。
type ConsumerGroup struct {
	members []*Consumer
}

// OpenConsumerGroup 在所有成员开始拉取前完成一次全组恢复检查；失败时关闭已创建的成员。
func OpenConsumerGroup(ctx context.Context, brokers []string, name string, size int, validate func(context.Context, string, map[int32]int64) error) (*ConsumerGroup, error) {
	if size < 1 || size > 16 {
		return nil, errors.New("消费组成员数须在 1 到 16 之间")
	}
	group := &ConsumerGroup{}
	for i := 0; i < size; i++ {
		member, err := NewConsumer(ctx, brokers, name)
		if err != nil {
			_ = group.CloseContext(ctx)
			return nil, err
		}
		group.members = append(group.members, member)
		if member.TopicID() != group.members[0].TopicID() {
			_ = group.CloseContext(ctx)
			return nil, errors.New("创建消费组期间 Topic 身份改变")
		}
	}
	first := group.members[0]
	for {
		offsets, err := first.CommittedOffsets(ctx)
		if err == nil {
			starts, rangeErr := first.logOffsets(ctx, -2)
			if rangeErr == nil {
				var ends map[int32]int64
				ends, rangeErr = first.logOffsets(ctx, -1)
				if rangeErr == nil {
					for partition, offset := range offsets {
						if max(offset, 0) < starts[partition] || offset > ends[partition] {
							rangeErr = fmt.Errorf("%w: %s 分区 %d 的消费位置超出保留日志范围", ErrRecoveryBlocked, name, partition)
							break
						}
					}
				}
			}
			if rangeErr != nil {
				_ = group.CloseContext(ctx)
				return nil, rangeErr
			}
			err = validate(ctx, first.TopicID(), offsets)
			if err == nil {
				return group, nil
			}
			_ = group.CloseContext(ctx)
			return nil, fmt.Errorf("消费组 %s 恢复检查: %w", name, err)
		}
		// 新 Broker 的组协调器可能晚于 Topic 就绪，只在启动预算内重试临时错误。
		if !kerr.IsRetriable(err) {
			_ = group.CloseContext(ctx)
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = group.CloseContext(ctx)
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Run 启动组内所有成员。任一成员失败就停止同组拉取，等在途处理结束后再统一复查。
func (group *ConsumerGroup) Run(ctx context.Context, process func(context.Context, ConsumedLike) error) error {
	groupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var first sync.Once
	var cause error
	for _, member := range group.members {
		wg.Add(1)
		// 各成员并行处理自己的分区，任一错误通过共享取消信号停止同组拉取。
		go func() {
			defer wg.Done()
			if err := member.Run(groupCtx, process); err != nil {
				// 同组并发错误只登记首个原因，避免重复写入退出结果。
				first.Do(func() {
					cause = err
					cancel()
				})
			}
		}()
	}
	wg.Wait()
	return cause
}

// RunBatch 为每个持久化成员保留独立批次；一名成员失败只停止本业务组的新拉取。
func (group *ConsumerGroup) RunBatch(ctx, processing context.Context, options config.WorkerBatch, repository *PersistenceRepository) error {
	if err := options.Validate(); err != nil {
		return err
	}
	groupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var first sync.Once
	var cause error
	for _, member := range group.members {
		wg.Add(1)
		// 拉取受组取消控制；已取批次仍受 Worker 处理期限和退出预算控制。
		go func() {
			defer wg.Done()
			if err := member.RunBatch(groupCtx, processing, options, repository); err != nil {
				first.Do(func() {
					cause = err
					cancel()
				})
			}
		}()
	}
	wg.Wait()
	return cause
}

// PendingRecords 只读取固定成员集合中的原子计数，供进程退出报告使用。
func (group *ConsumerGroup) PendingRecords() int64 {
	var total int64
	for _, member := range group.members {
		total += member.buffered.Load()
	}
	return total
}

// Close 供维护任务关闭组资源；常驻进程传入共享退出预算。
func (group *ConsumerGroup) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = group.CloseContext(ctx)
}

// CloseContext 顺序释放组内成员，所有成员消耗同一个剩余预算。
func (group *ConsumerGroup) CloseContext(ctx context.Context) error {
	var result error
	for _, member := range group.members {
		result = errors.Join(result, member.CloseContext(ctx))
	}
	return result
}
