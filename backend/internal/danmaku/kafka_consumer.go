package danmaku

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	mysqlerror "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Consumer 串行处理自己分区的记录；实时与缓存使用单条入口，Worker 使用批量入口。
type Consumer struct {
	client     *kgo.Client
	topicID    string
	group      string
	partitions []int32
	closeOnce  sync.Once
	closed     chan struct{}
	closeErr   error
	metrics    *Metrics
	buffered   atomic.Int64 // 已取出但尚未完成本轮处理和位移提交的消息数。
}

// NewConsumer 创建一个消费组成员，并要求 live.danmaku 已存在且有稳定 Topic UUID。
func NewConsumer(ctx context.Context, brokers []string, group string) (*Consumer, error) {
	if group == RecentCacheGroup {
		return newKafkaClient(ctx, brokers, group, kgo.ConsumerGroup(group), kgo.ConsumeTopics(Topic),
			kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(time.Now().Add(-5*time.Minute).UnixMilli())))
	}
	return newKafkaClient(ctx, brokers, group, kgo.ConsumerGroup(group), kgo.ConsumeTopics(Topic),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NoResetOffset().AtStart()))
}

// 维护命令也要验证相同的 Topic 和分区；省略订阅选项时只查询元数据和位移，不参与组内分配。
func newKafkaClient(ctx context.Context, brokers []string, group string, opts ...kgo.Opt) (*Consumer, error) {
	if len(brokers) == 0 || (group != RealtimeGroup && group != PersistenceGroup && group != RecentCacheGroup) {
		return nil, errors.New("Kafka 地址或消费组无效")
	}
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, opts...)...)
	if err != nil {
		return nil, err
	}
	consumer := &Consumer{client: client, group: group, closed: make(chan struct{})}
	initialized := false
	defer func() {
		if !initialized {
			_ = consumer.CloseContext(ctx)
		}
	}()
	request := kmsg.NewPtrMetadataRequest()
	name := Topic
	request.Topics = []kmsg.MetadataRequestTopic{{Topic: &name}}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("获取 Kafka Topic 元数据: %w", err)
	}
	if len(response.Topics) != 1 || response.Topics[0].ErrorCode != 0 || response.Topics[0].TopicID == [16]byte{} {
		return nil, errors.New("Kafka Topic 不存在或缺少稳定 UUID")
	}
	topicID := uuid.UUID(response.Topics[0].TopicID).String()
	if len(response.Topics[0].Partitions) != 16 {
		return nil, errors.New("live.danmaku 分区数必须为 16，变更需要迁移")
	}
	partitions := make([]int32, 0, 16)
	for _, part := range response.Topics[0].Partitions {
		if part.ErrorCode != 0 {
			return nil, errors.New("Kafka 分区元数据不可用")
		}
		partitions = append(partitions, part.Partition)
	}
	consumer.topicID, consumer.partitions = topicID, partitions
	initialized = true
	return consumer, nil
}

// TopicID 返回消费者绑定的 Kafka Topic UUID。
func (consumer *Consumer) TopicID() string { return consumer.topicID }

// Run 在业务处理或可靠隔离成功后提交位移；依赖故障不跳过记录。
// process 处理有效事件，quarantine 只在永久错误重试耗尽时保存原始记录。
func (consumer *Consumer) Run(ctx context.Context, process func(context.Context, Record) error, quarantine func(context.Context, FailedRecord) error) error {
	if process == nil || quarantine == nil {
		return errors.New("缺少消费处理或异常隔离函数")
	}
	for {
		fetches := consumer.client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			consumer.client.AllowRebalance()
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			consumer.client.AllowRebalance()
			return fmt.Errorf("Kafka 拉取失败: %v", errs)
		}
		var processingErr error
		// 对本次拉取到的记录顺序处理，成功或可靠隔离后才提交位置。
		fetches.EachRecord(func(record *kgo.Record) {
			if processingErr != nil {
				return
			}
			// 停止拉取后，已取出的记录仍有独立期限完成业务写入和 offset 提交。
			recordCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer done()
			if err := consumer.processRecord(recordCtx, record, process, quarantine); err != nil {
				processingErr = err
				return
			}
			if err := consumer.client.CommitRecords(recordCtx, record); err != nil {
				processingErr = fmt.Errorf("提交 Kafka 位移: %w", err)
			}
		})
		consumer.client.AllowRebalance()
		if processingErr != nil {
			return processingErr
		}
	}
}

// processRecord 的三次尝试共用单条记录预算；同一分区不会越过当前未完成记录。
func (consumer *Consumer) processRecord(ctx context.Context, raw *kgo.Record, process func(context.Context, Record) error, quarantine func(context.Context, FailedRecord) error) error {
	for attempt := 1; attempt <= 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := DecodeRecord(raw, consumer.topicID)
		code := "INVALID_EVENT"
		if err == nil {
			err = process(ctx, record)
			code = ""
			if errors.Is(err, ErrConflict) {
				code = "EVENT_CONFLICT"
			} else if errors.Is(err, ErrInvalidEvent) {
				code = "INVALID_EVENT"
			}
		}
		if err == nil {
			return nil
		}
		// 日志缺口、Topic 换代和恢复依据冲突不是单条坏消息，不能靠隔离解除保护。
		if errors.Is(err, ErrBlocked) {
			return err
		}
		if attempt < 3 {
			consumer.observeFailure("retry")
			timer := time.NewTimer(time.Duration(attempt) * 200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}
		// 三次失败后，格式错误或内容冲突才交给该组的隔离回调。依赖故障保留原位移，等恢复后重读。
		if code == "" {
			consumer.observeFailure("dependency_failed")
			return fmt.Errorf("弹幕事件处理重试耗尽，保留原位移: %w", err)
		}
		failed := FailedRecord{Raw: raw, TopicID: consumer.topicID, Group: consumer.group, Code: code, Cause: err, Attempts: attempt}
		if err := quarantine(ctx, failed); err != nil {
			consumer.observeFailure("quarantine_failed")
			return fmt.Errorf("保存弹幕异常记录失败，保留原位移: %w", err)
		}
		consumer.observeFailure("quarantined")
		// 不将原始正文或任意解码错误写入运行日志，原文和有界摘要保存在异常表。
		slog.Warn("danmaku_record_quarantined", "group", consumer.group, "topic_id", consumer.topicID, "partition", raw.Partition, "offset", raw.Offset, "error_code", code, "attempts", attempt)
		return nil
	}
	return errors.New("弹幕记录未完成处理")
}

// observeFailure 按当前消费组累计重试、隔离或依赖失败的指标。
func (consumer *Consumer) observeFailure(result string) {
	if consumer.metrics != nil {
		consumer.metrics.Failures.WithLabelValues(consumer.group, result).Inc()
	}
}

// persistenceBatch 归单个消费者调用所有，不跨轮复用；overflow 是字节边界处已取出的至多一条消息。
type persistenceBatch struct {
	records  []*kgo.Record
	overflow *kgo.Record
	started  time.Time
	bytes    int
	reason   string
}

// RunBatch 只供持久化组使用；ctx 停止新拉取，processing 约束停机时仍在收尾的批次。
func (consumer *Consumer) RunBatch(ctx, processing context.Context, options config.WorkerBatch, repository *Repository) error {
	if consumer.group != PersistenceGroup || repository == nil {
		return errors.New("批量入口仅接受弹幕持久化组和有效仓储")
	}
	if err := options.Validate(); err != nil {
		return err
	}
	for ctx.Err() == nil {
		if err := consumer.runPersistenceBatch(ctx, processing, options, repository); err != nil {
			return err
		}
	}
	return nil
}

// runPersistenceBatch 在一次所有权保护内处理主批和溢出消息，全部收尾后才允许再均衡。
func (consumer *Consumer) runPersistenceBatch(ctx, processing context.Context, options config.WorkerBatch, repository *Repository) error {
	defer consumer.client.AllowRebalance()
	defer consumer.buffered.Store(0)
	batch, err := consumer.collectPersistenceBatch(ctx, options)
	if err != nil || len(batch.records) == 0 {
		return err
	}
	// 十秒从第一条入批开始计时，凑批、重试、逐条回退和提交都使用剩余时间。
	batchCtx, cancel := context.WithDeadline(processing, batch.started.Add(10*time.Second))
	defer cancel()
	err = consumer.flushPersistenceBatch(batchCtx, batch.records, repository)
	if err == nil && batch.overflow != nil {
		// 不能带着已拉取的消息释放分区；边界处的一条在同一预算内单独收尾。
		err = consumer.flushPersistenceBatch(batchCtx, []*kgo.Record{batch.overflow}, repository)
	}
	slog.Debug("worker_batch_finished", "group", consumer.group, "records", len(batch.records), "bytes", batch.bytes,
		"trigger", batch.reason, "overflow", batch.overflow != nil, "completed", err == nil, "duration", time.Since(batch.started))
	return err
}

// collectPersistenceBatch 收到第一条才启动唯一凑批期限；数量、时间和字节任一满足即返回。
func (consumer *Consumer) collectPersistenceBatch(ctx context.Context, options config.WorkerBatch) (persistenceBatch, error) {
	batch := persistenceBatch{records: make([]*kgo.Record, 0, options.Size)}
	first, err := consumer.pollPersistenceRecord(ctx)
	if err != nil || first == nil {
		return batch, err
	}
	batch.started = time.Now()
	batch.records = append(batch.records, first)
	batch.bytes = persistenceRecordBytes(first)
	consumer.buffered.Store(1)
	if options.Size == 1 {
		batch.reason = "count"
		return batch, nil
	}
	if batch.bytes >= options.MaxBytes {
		// 超大的单条消息仍交给既有解码或坏消息规则，不能丢弃或无限等待。
		batch.reason = "bytes"
		return batch, nil
	}
	deadline := batch.started.Add(options.Wait)
	collection, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for {
		if !deadline.After(time.Now()) {
			batch.reason = "time"
			return batch, nil
		}
		record, err := consumer.pollPersistenceRecord(collection)
		if err != nil {
			return batch, err
		}
		if record == nil {
			batch.reason = "time"
			if ctx.Err() != nil {
				batch.reason = "shutdown"
			}
			return batch, nil
		}
		size := persistenceRecordBytes(record)
		if batch.bytes+size > options.MaxBytes {
			batch.overflow = record
			batch.reason = "bytes"
			consumer.buffered.Store(int64(len(batch.records) + 1))
			return batch, nil
		}
		batch.records = append(batch.records, record)
		batch.bytes += size
		consumer.buffered.Store(int64(len(batch.records)))
		if len(batch.records) >= options.Size {
			batch.reason = "count"
			return batch, nil
		}
		if batch.bytes >= options.MaxBytes {
			batch.reason = "bytes"
			return batch, nil
		}
	}
}

// pollPersistenceRecord 只从 SDK 取一条；期望的期限或取消返回空值，真正的 Broker 错误仍传出。
func (consumer *Consumer) pollPersistenceRecord(ctx context.Context) (*kgo.Record, error) {
	for {
		fetches := consumer.client.PollRecords(ctx, 1)
		for _, failure := range fetches.Errors() {
			if ctx.Err() == nil || !errors.Is(failure.Err, ctx.Err()) {
				return nil, fmt.Errorf("Kafka 批量拉取失败: %w", failure.Err)
			}
		}
		records := fetches.Records()
		if len(records) > 0 {
			return records[0], nil
		}
		if ctx.Err() != nil {
			return nil, nil
		}
	}
}

// persistenceRecordBytes 计算消息实际内容字节，SDK 对象和网络缓冲另有开销。
func persistenceRecordBytes(record *kgo.Record) int {
	size := len(record.Key) + len(record.Value)
	for _, header := range record.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return size
}

// flushPersistenceBatch 正常路径批量写入并一次提交各分区位置，只有明确的数据问题才退回单条。
func (consumer *Consumer) flushPersistenceBatch(ctx context.Context, raw []*kgo.Record, repository *Repository) error {
	records := make([]Record, 0, len(raw))
	for _, record := range raw {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoded, err := DecodeRecord(record, consumer.topicID)
		if err != nil {
			return consumer.persistIndividually(ctx, raw, repository)
		}
		records = append(records, decoded)
	}
	for attempt := 1; attempt <= 3; attempt++ {
		err := repository.PersistBatch(ctx, records)
		if err == nil {
			for _, record := range records {
				consumer.observePersisted(record)
			}
			// CommitRecords 按 Topic/分区取批内最高已完成位置，不使用整批最后一条代替全部分区。
			if err := consumer.client.CommitRecords(ctx, raw...); err != nil {
				return fmt.Errorf("批量提交弹幕位移: %w", err)
			}
			consumer.buffered.Add(-int64(len(raw)))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrBlocked) {
			return err
		}
		if persistenceNeedsSingle(err) {
			return consumer.persistIndividually(ctx, raw, repository)
		}
		if attempt == 3 {
			consumer.observeFailure("dependency_failed")
			return fmt.Errorf("弹幕批量写库重试耗尽，保留未完成位移: %w", err)
		}
		consumer.observeFailure("retry")
		timer := time.NewTimer(time.Duration(attempt) * 200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return errors.New("弹幕批次未完成")
}

// persistenceNeedsSingle 只对重复键和明确数据约束错误拆批，断连、死锁或表结构故障不拆成大量请求。
func persistenceNeedsSingle(err error) bool {
	if errors.Is(err, ErrInvalidEvent) || errors.Is(err, ErrConflict) {
		return true
	}
	var failure *mysqlerror.MySQLError
	if !errors.As(err, &failure) {
		return false
	}
	switch failure.Number {
	case 1062, 1264, 1292, 1366, 1406, 1452, 3819:
		return true
	default:
		return false
	}
}

// persistIndividually 沿用现有三次尝试和可靠隔离规则，所有消息共用批次剩余时间。
func (consumer *Consumer) persistIndividually(ctx context.Context, raw []*kgo.Record, repository *Repository) error {
	// 只有真实明细事务成功才记录落库延迟，被隔离的坏消息不计入正常持久化样本。
	process := func(ctx context.Context, record Record) error {
		if err := repository.Persist(ctx, record); err != nil {
			return err
		}
		consumer.observePersisted(record)
		return nil
	}
	for _, record := range raw {
		if err := consumer.processRecord(ctx, record, process, repository.Quarantine); err != nil {
			return err
		}
		if err := consumer.client.CommitRecords(ctx, record); err != nil {
			return fmt.Errorf("回退处理提交弹幕位移: %w", err)
		}
		consumer.buffered.Add(-1)
	}
	return nil
}

// observePersisted 保留每条事件的生产至落库延迟口径，不把一整批误计成一条事件。
func (consumer *Consumer) observePersisted(record Record) {
	if consumer.metrics != nil && !record.ProducedAt.IsZero() && time.Now().After(record.ProducedAt) {
		consumer.metrics.Persist.Observe(time.Since(record.ProducedAt).Seconds())
	}
}

// Close 供独立维护任务做短预算收尾；常驻进程统一使用 CloseContext。
func (consumer *Consumer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = consumer.CloseContext(ctx)
}

// CloseContext 必须在 Run 退出后调用；先有限等待离组，再关闭 SDK。
func (consumer *Consumer) CloseContext(ctx context.Context) error {
	consumer.closeOnce.Do(func() {
		go func() {
			consumer.client.AllowRebalance()
			consumer.closeErr = consumer.client.LeaveGroupContext(ctx)
			consumer.client.Close()
			close(consumer.closed)
		}()
	})
	select {
	case <-consumer.closed:
		return consumer.closeErr
	case <-ctx.Done():
		return fmt.Errorf("consumer group=%s: %w", consumer.group, ctx.Err())
	}
}

// CommittedOffsets 读取消费组的已提交位置；-1 表示该分区尚无位置。
func (consumer *Consumer) CommittedOffsets(ctx context.Context) (map[int32]int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = consumer.group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: Topic, Partitions: consumer.partitions}}
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = consumer.group
	group.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: Topic, Partitions: consumer.partitions}}
	req.Groups = []kmsg.OffsetFetchRequestGroup{group}
	response, err := req.RequestWith(ctx, consumer.client)
	if err != nil {
		return nil, err
	}
	result := make(map[int32]int64, len(consumer.partitions))
	if response.Version >= 8 {
		if len(response.Groups) != 1 {
			return nil, errors.New("读取 Kafka 消费组位移失败")
		}
		if err := kerr.ErrorForCode(response.Groups[0].ErrorCode); err != nil {
			return nil, fmt.Errorf("读取 Kafka 消费组位移: %w", err)
		}
		for _, topic := range response.Groups[0].Topics {
			if topic.Topic == Topic {
				for _, part := range topic.Partitions {
					if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
						return nil, fmt.Errorf("读取 Kafka 分区位移: %w", err)
					}
					result[part.Partition] = part.Offset
				}
			}
		}
	} else {
		if err := kerr.ErrorForCode(response.ErrorCode); err != nil {
			return nil, fmt.Errorf("读取 Kafka 消费组位移: %w", err)
		}
		for _, topic := range response.Topics {
			if topic.Topic == Topic {
				for _, part := range topic.Partitions {
					if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
						return nil, fmt.Errorf("读取 Kafka 分区位移: %w", err)
					}
					result[part.Partition] = part.Offset
				}
			}
		}
	}
	if len(result) != len(consumer.partitions) {
		return nil, errors.New("Kafka 返回的分区位移不完整")
	}
	return result, nil
}

// logOffsets 查询日志起点（-2）或末端（-1）；位置都是下一条记录的位置。
func (consumer *Consumer) logOffsets(ctx context.Context, timestamp int64) (map[int32]int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.ListOffsetsRequestTopic{Topic: Topic}
	for _, partition := range consumer.partitions {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition, part.Timestamp = partition, timestamp
		topic.Partitions = append(topic.Partitions, part)
	}
	request.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	response, err := request.RequestWith(ctx, consumer.client)
	if err != nil {
		return nil, err
	}
	if len(response.Topics) != 1 || response.Topics[0].Topic != Topic || len(response.Topics[0].Partitions) != 16 {
		return nil, errors.New("Kafka 日志位置不完整")
	}
	offsets := make(map[int32]int64, 16)
	for _, part := range response.Topics[0].Partitions {
		if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
			return nil, err
		}
		offsets[part.Partition] = part.Offset
	}
	return offsets, nil
}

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
						if !(name == RecentCacheGroup && offset < 0) && (max(offset, 0) < starts[partition] || offset > ends[partition]) {
							rangeErr = fmt.Errorf("%w: %s 分区 %d 的消费位置超出保留日志范围", ErrBlocked, name, partition)
							break
						}
					}
				}
			}
			if rangeErr != nil {
				_ = group.CloseContext(ctx)
				return nil, rangeErr
			}
			ends, endErr := first.logOffsets(ctx, -1)
			if endErr != nil {
				_ = group.CloseContext(ctx)
				return nil, endErr
			}
			for partition, offset := range offsets {
				if offset < 0 && ends[partition] == 0 {
					offsets[partition] = 0
				}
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
func (group *ConsumerGroup) Run(ctx context.Context, process func(context.Context, Record) error, quarantine func(context.Context, FailedRecord) error) error {
	groupCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var first sync.Once
	var cause error
	for _, member := range group.members {
		wg.Add(1)
		// 每个成员独立消费所分配的分区，首个失败会取消整组的新拉取。
		go func() {
			defer wg.Done()
			if err := member.Run(groupCtx, process, quarantine); err != nil {
				// 并发失败只保留第一个原因，统一触发同组取消。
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

// RunBatch 仅由 Worker 调用，每个成员串行处理自己的有界批次并保留组内失败取消机制。
func (group *ConsumerGroup) RunBatch(ctx, processing context.Context, options config.WorkerBatch, repository *Repository) error {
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
		// 实时组和缓存组继续使用原 Run，这里只并行运行持久化成员。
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

// PendingRecords 汇总各成员仍在收尾的消息，不读取由处理协程独占的切片。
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

// ObserveLag 在组运行期间只查询进度，不改变组位置。
func (group *ConsumerGroup) ObserveLag(ctx context.Context, metrics *Metrics) error {
	if len(group.members) == 0 {
		return errors.New("消费组尚未创建")
	}
	first := group.members[0]
	ends, err := first.logOffsets(ctx, -1)
	if err != nil {
		return err
	}
	positions, err := first.CommittedOffsets(ctx)
	if err != nil {
		return err
	}
	for partition, end := range ends {
		metrics.Lag.WithLabelValues(first.group, strconv.Itoa(int(partition))).Set(float64(max(end-max(positions[partition], 0), 0)))
	}
	return nil
}

// RunObserved 的采样协程随本次组运行创建和回收，不能跨会话复用。
func (group *ConsumerGroup) RunObserved(ctx context.Context, process func(context.Context, Record) error, quarantine func(context.Context, FailedRecord) error, metrics *Metrics) error {
	child, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	name := group.members[0].group
	metrics.Consumer.WithLabelValues(name).Set(1)
	// 后台采样消费进度与积压，主消费结束后通过取消信号收尾。
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			check, finish := context.WithTimeout(child, time.Second)
			_ = group.ObserveLag(check, metrics)
			finish()
			select {
			case <-child.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	for _, member := range group.members {
		member.metrics = metrics
	}
	err := group.Run(child, process, quarantine)
	cancel()
	<-done
	metrics.Consumer.WithLabelValues(name).Set(0)
	return err
}

// RunObservedBatch 为 Worker 的批量入口保留逐分区积压与运行状态采样，生命周期不跨消费会话。
func (group *ConsumerGroup) RunObservedBatch(ctx, processing context.Context, options config.WorkerBatch, repository *Repository, metrics *Metrics) error {
	child, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	name := group.members[0].group
	metrics.Consumer.WithLabelValues(name).Set(1)
	for _, member := range group.members {
		member.metrics = metrics
	}
	// 采样独立于批次写入，消费结束后取消并等待，不能跨重开复用。
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			check, finish := context.WithTimeout(child, time.Second)
			_ = group.ObserveLag(check, metrics)
			finish()
			select {
			case <-child.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	err := group.RunBatch(child, processing, options, repository)
	cancel()
	<-done
	metrics.Consumer.WithLabelValues(name).Set(0)
	return err
}
