package danmaku

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Producer 负责将事件写入 Kafka；不负责业务准入和消费端去重。
type Producer struct {
	client                   *kgo.Client
	mu                       sync.Mutex
	paused, closing, drained bool
	pending                  int
	pendingBytes             int64
	changed                  chan struct{}
	closeOnce                sync.Once
	closed                   chan struct{}
	drain                    chan struct{}
}

const producerRecordLimit = 10000
const producerByteLimit = 16 * 1024 * 1024

var errProducerPaused = errors.New("Kafka 生产准入已暂停")

// NewProducer 创建使用 Java 兼容分区、全部副本确认和幂等发送的客户端。
func NewProducer(brokers []string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("至少需要一个 Kafka Broker 地址")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerBatchMaxBytes(48*1024),
		kgo.RecordDeliveryTimeout(5*time.Second),
		kgo.MaxBufferedRecords(producerRecordLimit),
		kgo.MaxBufferedBytes(producerByteLimit),
	)
	if err != nil {
		return nil, fmt.Errorf("创建 Kafka Producer: %w", err)
	}
	return &Producer{client: client, changed: make(chan struct{}), closed: make(chan struct{}), drain: make(chan struct{}, 1)}, nil
}

// Publish 等待 Kafka 确认；返回错误不能证明消息没有进入 Kafka。
func (producer *Producer) Publish(ctx context.Context, event Event) error {
	record, err := event.KafkaRecord()
	if err != nil {
		return err
	}
	// 诊断头不属于冻结事件，不参与业务身份；重试观测本次接收至入队。
	if received, ok := ctx.Value(receivedAtKey{}).(time.Time); ok {
		record.Headers = []kgo.RecordHeader{{Key: "api_received_at_ns", Value: []byte(strconv.FormatInt(received.UnixNano(), 10))}}
	}
	if err := producer.send(ctx, record); err != nil {
		return fmt.Errorf("发送弹幕事件结果未确认: %w", err)
	}
	return nil
}

// send 将有限容量的记录交给 SDK；调用方超时只结束等待，不冒充底层消息已取消。
func (producer *Producer) send(ctx context.Context, record *kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	size := int64(len(record.Key) + len(record.Value) + len(record.Topic))
	for _, header := range record.Headers {
		size += int64(len(header.Key) + len(header.Value))
	}
	result := make(chan error, 1)
	producer.mu.Lock()
	if producer.closing || producer.paused {
		producer.mu.Unlock()
		return errProducerPaused
	}
	if producer.pending >= producerRecordLimit || producer.pendingBytes+size > producerByteLimit {
		producer.mu.Unlock()
		return kgo.ErrMaxBuffered
	}
	producer.pending++
	producer.pendingBytes += size
	// TryProduce 只尝试 SDK 入队，不等待网络确认或缓冲空位。回调只做短记账和一次非阻塞结果交接。
	producer.client.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
		producer.mu.Lock()
		producer.pending--
		producer.pendingBytes -= size
		if producer.pending == 0 {
			close(producer.changed)
			producer.changed = make(chan struct{})
		}
		producer.mu.Unlock()
		result <- err
	})
	producer.mu.Unlock()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// 同时到达时优先交回已经确认的结果；未确认的结果仍可能稍后成功。
		select {
		case err := <-result:
			return err
		default:
			return ctx.Err()
		}
	}
}

// StopProducing 永久关闭新生产准入，供退出协调使用；不会中断已经交给 SDK 的记录。
func (producer *Producer) StopProducing() {
	producer.mu.Lock()
	producer.closing = true
	producer.mu.Unlock()
}

// Close 兼容一次性维护调用；进程退出必须传入共享预算调用 CloseContext。
func (producer *Producer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = producer.CloseContext(ctx)
}

// CloseContext 只启动一次 SDK 关闭，观察超时不会伪装成真实发送及回调已经结束。
func (producer *Producer) CloseContext(ctx context.Context) error {
	producer.closeOnce.Do(func() {
		producer.StopProducing()
		go func() {
			producer.client.Close()
			for {
				producer.mu.Lock()
				if producer.pending == 0 {
					producer.mu.Unlock()
					break
				}
				changed := producer.changed
				producer.mu.Unlock()
				<-changed
			}
			close(producer.closed)
		}()
	})
	select {
	case <-producer.closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("producer pending=%d: %w", producer.Pending(), ctx.Err())
	}
}

// Drain 先封闭本生产者的新准入，再等待全部真实发送及回调完成。失败后保持暂停。
func (producer *Producer) Drain(ctx context.Context) error {
	select {
	case producer.drain <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-producer.drain }()
	producer.mu.Lock()
	producer.paused = true
	producer.drained = false
	producer.mu.Unlock()
	if err := producer.client.Flush(ctx); err != nil {
		return err
	}
	producer.mu.Lock()
	defer producer.mu.Unlock()
	if producer.pending != 0 {
		return errors.New("Kafka 仍有未完成发送")
	}
	producer.drained = true
	return nil
}

// Resume 只在成功排空后重新开放准入；失败的 Drain 不能被恢复流程绕过。
func (producer *Producer) Resume() error {
	producer.mu.Lock()
	defer producer.mu.Unlock()
	if producer.closing || (producer.paused && !producer.drained) {
		return errProducerPaused
	}
	producer.paused = false
	return nil
}

// Pending 返回仍未完成回调的记录数，供关闭报告使用，不把调用方超时当作完成。
func (producer *Producer) Pending() int {
	producer.mu.Lock()
	defer producer.mu.Unlock()
	return producer.pending
}

// Ping 检查 Producer 是否能连接 Kafka Broker。
func (producer *Producer) Ping(ctx context.Context) error { return producer.client.Ping(ctx) }

// HasEvents 只检查日志末端，帮助识别 Redis 请求账本丢失后的旧请求风险。
func (producer *Producer) HasEvents(ctx context.Context) (bool, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.ListOffsetsRequestTopic{Topic: Topic}
	for partition := int32(0); partition < 16; partition++ {
		item := kmsg.NewListOffsetsRequestTopicPartition()
		item.Partition, item.Timestamp = partition, -1
		topic.Partitions = append(topic.Partitions, item)
	}
	request.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	response, err := request.RequestWith(ctx, producer.client)
	if err != nil {
		return false, err
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 16 {
		return false, errors.New("弹幕日志元数据不完整")
	}
	any := false
	for _, item := range response.Topics[0].Partitions {
		if err := kerr.ErrorForCode(item.ErrorCode); err != nil {
			return false, err
		}
		if item.Offset > 0 {
			any = true
		}
	}
	return any, nil
}
