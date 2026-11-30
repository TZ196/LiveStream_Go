package likes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/config"
	mysqlerror "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Consumer 串行处理自己分区的记录；实时消费使用单条入口，Worker 使用批量入口。
type Consumer struct {
	client     *kgo.Client
	topicID    string
	group      string
	partitions []int32
	closeOnce  sync.Once
	closed     chan struct{}
	closeErr   error
	buffered   atomic.Int64 // 已取出但还未完成本轮处理和位移提交的消息数。
}

// NewConsumer 创建一个消费组成员，并要求 live.events 已存在且有稳定 Topic UUID。
func NewConsumer(ctx context.Context, brokers []string, group string) (*Consumer, error) {
	return newKafkaClient(ctx, brokers, group, kgo.ConsumerGroup(group), kgo.ConsumeTopics("live.events"),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NoResetOffset().AtStart()))
}

// 维护命令也要验证相同的 Topic 和分区；省略订阅选项时只查询元数据和位移，不参与组内分配。
func newKafkaClient(ctx context.Context, brokers []string, group string, opts ...kgo.Opt) (*Consumer, error) {
	if len(brokers) == 0 || (group != "live-realtime" && group != "live-persistence") {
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
	name := "live.events"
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
		return nil, errors.New("live.events 分区数必须为 16，变更需要迁移")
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

// Run 在处理成功后同步提交位移；失败时停止，避免越过未处理的记录。
// 调用方必须核对已存在投影与提交位移，并协调进程重启和恢复。
func (consumer *Consumer) Run(ctx context.Context, process func(context.Context, ConsumedLike) error) error {
	if process == nil {
		return errors.New("缺少消费处理函数")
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
		// 逐条解码、处理并同步提交位置，任一步失败都保留后续记录待重放。
		fetches.EachRecord(func(record *kgo.Record) {
			if processingErr != nil {
				return
			}
			// 停止拉取后，已取出的记录仍有独立期限完成业务写入和 offset 提交。
			recordCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer done()
			// 每组每条记录在入口校验一次，仓储和内存分发都使用同一份事件。
			decoded, err := DecodeLikeRecord(record, consumer.topicID)
			if err != nil {
				processingErr = fmt.Errorf("%w: Kafka 事件无效: %v", ErrRecoveryBlocked, err)
				return
			}
			if err := process(recordCtx, decoded); err != nil {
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

// persistenceBatch 归单个消费者调用所有，不跨轮复用；overflow 是字节边界处已取出的至多一条消息。
type persistenceBatch struct {
	records  []*kgo.Record
	overflow *kgo.Record
	started  time.Time
	bytes    int
	reason   string
}

// RunBatch 只供持久化组使用；ctx 停止新拉取，processing 约束停机时仍在收尾的批次。
func (consumer *Consumer) RunBatch(ctx, processing context.Context, options config.WorkerBatch, repository *PersistenceRepository) error {
	if consumer.group != "live-persistence" || repository == nil {
		return errors.New("批量入口仅接受点赞持久化组和有效仓储")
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
func (consumer *Consumer) runPersistenceBatch(ctx, processing context.Context, options config.WorkerBatch, repository *PersistenceRepository) error {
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
func (consumer *Consumer) flushPersistenceBatch(ctx context.Context, raw []*kgo.Record, repository *PersistenceRepository) error {
	records := make([]ConsumedLike, 0, len(raw))
	for _, record := range raw {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoded, err := DecodeLikeRecord(record, consumer.topicID)
		if err != nil {
			return consumer.persistIndividually(ctx, raw, repository)
		}
		records = append(records, decoded)
	}
	for attempt := 1; attempt <= 3; attempt++ {
		err := repository.PersistLikeBatch(ctx, records)
		if err == nil {
			// CommitRecords 按 Topic/分区取批内最高已完成位置，不使用整批最后一条代替全部分区。
			if err := consumer.client.CommitRecords(ctx, raw...); err != nil {
				return fmt.Errorf("批量提交点赞位移: %w", err)
			}
			consumer.buffered.Add(-int64(len(raw)))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if persistenceNeedsSingle(err) {
			return consumer.persistIndividually(ctx, raw, repository)
		}
		if attempt == 3 {
			return fmt.Errorf("点赞批量写库重试耗尽，保留未完成位移: %w", err)
		}
		timer := time.NewTimer(time.Duration(attempt) * 200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return errors.New("点赞批次未完成")
}

// persistenceNeedsSingle 只对重复键和明确数据约束错误拆批，断连、死锁或表结构故障不拆成大量请求。
func persistenceNeedsSingle(err error) bool {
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

// persistIndividually 按原顺序核对重复和冲突，每完成一条才提交该条位置，不越过失败记录。
func (consumer *Consumer) persistIndividually(ctx context.Context, raw []*kgo.Record, repository *PersistenceRepository) error {
	for _, record := range raw {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoded, err := DecodeLikeRecord(record, consumer.topicID)
		if err != nil {
			return fmt.Errorf("%w: Kafka 事件无效: %v", ErrRecoveryBlocked, err)
		}
		if err := repository.PersistLike(ctx, decoded); err != nil {
			return err
		}
		if err := consumer.client.CommitRecords(ctx, record); err != nil {
			return fmt.Errorf("回退处理提交点赞位移: %w", err)
		}
		consumer.buffered.Add(-1)
	}
	return nil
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
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: "live.events", Partitions: consumer.partitions}}
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = consumer.group
	group.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: "live.events", Partitions: consumer.partitions}}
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
			if topic.Topic == "live.events" {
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
			if topic.Topic == "live.events" {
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
	topic := kmsg.ListOffsetsRequestTopic{Topic: "live.events"}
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
	if len(response.Topics) != 1 || response.Topics[0].Topic != "live.events" || len(response.Topics[0].Partitions) != 16 {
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

// requireInactive 检查当前消费组已无活跃成员，供恢复期间安全对齐位移。
func (consumer *Consumer) requireInactive(ctx context.Context) error {
	request := kmsg.NewPtrDescribeGroupsRequest()
	request.Groups = []string{consumer.group}
	response, err := request.RequestWith(ctx, consumer.client)
	if err != nil {
		return err
	}
	if len(response.Groups) != 1 {
		return errors.New("Kafka 消费组状态不完整")
	}
	group := response.Groups[0]
	if err := kerr.ErrorForCode(group.ErrorCode); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return err
	}
	if len(group.Members) != 0 {
		return fmt.Errorf("消费组 %s 仍有活跃成员", consumer.group)
	}
	return nil
}

// resetOffsets 只在已停写且实时组全部退出的重建窗口使用，正常重启不调用。
func (consumer *Consumer) resetOffsets(ctx context.Context, offsets map[int32]int64) error {
	for {
		err := consumer.resetOffsetsOnce(ctx, offsets)
		if err == nil || !kerr.IsRetriable(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// resetOffsetsOnce 向已退出的消费组提交完整恢复位置，并读回确认实际生效值。
func (consumer *Consumer) resetOffsetsOnce(ctx context.Context, offsets map[int32]int64) error {
	if err := consumer.requireInactive(ctx); err != nil {
		return err
	}
	request := kmsg.NewPtrOffsetCommitRequest()
	request.Group = consumer.group
	topic := kmsg.OffsetCommitRequestTopic{Topic: "live.events"}
	for _, partition := range consumer.partitions {
		part := kmsg.NewOffsetCommitRequestTopicPartition()
		part.Partition = partition
		var exists bool
		part.Offset, exists = offsets[partition]
		if !exists || part.Offset < 0 {
			return errors.New("恢复位置不完整或无效")
		}
		topic.Partitions = append(topic.Partitions, part)
	}
	request.Topics = []kmsg.OffsetCommitRequestTopic{topic}
	response, err := request.RequestWith(ctx, consumer.client)
	if err != nil {
		return err
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 16 {
		return errors.New("恢复位置响应不完整")
	}
	for _, part := range response.Topics[0].Partitions {
		if err := kerr.ErrorForCode(part.ErrorCode); err != nil {
			return err
		}
	}
	actual, err := consumer.CommittedOffsets(ctx)
	if err != nil {
		return err
	}
	if !maps.Equal(actual, offsets) {
		return errors.New("恢复位置读回校验失败")
	}
	return nil
}

// verifyReplay 核对仍保留日志内已经投影的事件。即使位置相等，也不能忽略去重键单独丢失。
// 此读取不加入消费组或提交位移；只有未提交的区间才受在线重放年龄限制。
func (consumer *Consumer) verifyReplay(ctx context.Context, brokers []string, projection *ProjectionRepository, starts, committed, projected map[int32]int64) error {
	partitions := make(map[int32]kgo.Offset)
	positions := make(map[int32]int64)
	for partition, end := range projected {
		start := starts[partition]
		if end > start {
			partitions[partition] = kgo.NewOffset().At(start)
			positions[partition] = start
		}
	}
	if len(partitions) == 0 {
		return nil
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"live.events": partitions}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxBytes(1024*1024), kgo.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		return err
	}
	// 重放核验只有 Kafka 资源，关闭观察也必须沿用本次核验的剩余预算。
	readerOwner := &Consumer{client: reader, group: "projection-replay", closed: make(chan struct{})}
	defer func() { _ = readerOwner.CloseContext(ctx) }()
	for len(positions) > 0 {
		fetched := reader.PollRecords(ctx, 256)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if len(fetched.Errors()) != 0 {
			return fmt.Errorf("%w: 无法读取领先区间的去重依据", ErrProjectionRecovery)
		}
		for _, raw := range fetched.Records() {
			position, needed := positions[raw.Partition]
			if !needed {
				continue
			}
			if raw.Offset != position {
				return fmt.Errorf("%w: 分区 %d 的核验区间有缺口", ErrProjectionRecovery, raw.Partition)
			}
			record, err := DecodeLikeRecord(raw, consumer.topicID)
			if err != nil {
				return fmt.Errorf("%w: 核验日志事件无效: %v", ErrRecoveryBlocked, err)
			}
			age := time.Since(time.UnixMilli(record.Event.Timestamp))
			if raw.Offset >= max(committed[raw.Partition], 0) && age >= 8*24*time.Hour {
				return fmt.Errorf("%w: 重放超过在线去重窗口", ErrProjectionRecovery)
			}
			key := "ls:v1:projection:" + projection.epoch + ":processed:" + record.Event.EventID
			fingerprint, err := projection.client.Get(ctx, key).Result()
			// 保护窗口之外的已提交历史不再允许客户端重新发布，标记可正常到期。
			if age >= 9*24*time.Hour && errors.Is(err, redis.Nil) {
				err = nil
				fingerprint = record.Event.UserID + ":" + record.Event.RequestHash
			}
			if errors.Is(err, redis.Nil) {
				return fmt.Errorf("%w: 分区 %d 位于 %s 的事件缺少去重依据", ErrProjectionRecovery, raw.Partition, strconv.FormatInt(position, 10))
			}
			if err != nil {
				return err
			}
			if fingerprint != record.Event.UserID+":"+record.Event.RequestHash {
				return fmt.Errorf("%w: 领先区间事件指纹冲突", ErrRecoveryBlocked)
			}
			positions[raw.Partition] = record.NextOffset
			if record.NextOffset == projected[raw.Partition] {
				delete(positions, raw.Partition)
			}
		}
	}
	return nil
}
