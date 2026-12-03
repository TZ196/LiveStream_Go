package danmaku

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// FailedRecord 保留无法解码的原始 Kafka 位置；不能依赖 Event 中可能缺失的字段。
type FailedRecord struct {
	Raw      *kgo.Record
	TopicID  string
	Group    string
	Code     string
	Cause    error
	Attempts int
}

// FailedEvent 是可追查的异常记录，不是已成功持久化的正常弹幕。
type FailedEvent struct {
	ConsumerGroup     string `gorm:"primaryKey"`
	TopicID           string `gorm:"primaryKey"`
	PartitionID       int32  `gorm:"primaryKey;autoIncrement:false"`
	RecordOffset      int64  `gorm:"primaryKey;autoIncrement:false"`
	RawKey            []byte
	RawPayload        []byte
	KeyHash           string
	PayloadHash       string
	KeyBytes          uint64
	PayloadBytes      uint64
	Truncated         bool
	ErrorCode         string
	ErrorMessage      string
	Attempts          int
	Status            string
	ResolutionDetails string
	FirstFailedAt     time.Time `gorm:"type:datetime(3);default:CURRENT_TIMESTAMP(3)"`
	ResolvedAt        *time.Time
}

// TableName 指定持久隔离记录使用 failed_events 表。
func (FailedEvent) TableName() string { return "failed_events" }

// Quarantine 保存实时组的单个异常。Worker 在自己的批量事务中写异常和检查点。
func (repository *Repository) Quarantine(ctx context.Context, failed FailedRecord) error {
	if failed.Group != RealtimeGroup {
		return errors.New("实时隔离入口只接受弹幕实时组")
	}
	row, err := newFailedEvent(failed)
	if err != nil {
		return err
	}
	return repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
			return err
		}
		var existing FailedEvent
		err := tx.Where("consumer_group = ? AND topic_id = ? AND partition_id = ? AND record_offset = ?",
			row.ConsumerGroup, row.TopicID, row.PartitionID, row.RecordOffset).Take(&existing).Error
		if err != nil {
			return err
		}
		if !existing.matchesRaw(failed.Raw) {
			return ErrBlocked
		}
		return nil
	})
}

// validSource 校验 Kafka 给出的位置，坏正文可以隔离，来源不明不能推进位移。
func validSource(raw *kgo.Record) bool {
	return raw != nil && raw.Topic == Topic && raw.Partition >= 0 && raw.Partition < 16 && raw.Offset >= 0 && raw.Offset < 1<<63-1
}

func validTopicID(id string) bool {
	topic, err := uuid.Parse(id)
	return err == nil && topic != uuid.Nil && topic.String() == id
}

func newFailedEvent(failed FailedRecord) (FailedEvent, error) {
	raw := failed.Raw
	if !validSource(raw) || !validTopicID(failed.TopicID) {
		return FailedEvent{}, errors.New("弹幕异常来源位置或 Topic 身份无效")
	}
	if failed.Group != RealtimeGroup && failed.Group != PersistenceGroup {
		return FailedEvent{}, errors.New("弹幕异常消费组无效")
	}
	if failed.Cause == nil || failed.Attempts < 1 || failed.Attempts > 3 {
		return FailedEvent{}, errors.New("异常原因或尝试次数无效")
	}
	if failed.Code != "INVALID_EVENT" && failed.Code != "EVENT_CONFLICT" {
		return FailedEvent{}, errors.New("只有确定的永久事件错误可以隔离")
	}
	keyHash := sha256.Sum256(raw.Key)
	payloadHash := sha256.Sum256(raw.Value)
	message := []rune(strings.ToValidUTF8(failed.Cause.Error(), "�"))
	if len(message) > 512 {
		message = message[:512]
	}
	row := FailedEvent{
		ConsumerGroup: failed.Group,
		TopicID:       failed.TopicID,
		PartitionID:   raw.Partition,
		RecordOffset:  raw.Offset,
		RawKey:        retainRaw(raw.Key),
		RawPayload:    retainRaw(raw.Value),
		KeyHash:       hex.EncodeToString(keyHash[:]),
		PayloadHash:   hex.EncodeToString(payloadHash[:]),
		KeyBytes:      uint64(len(raw.Key)),
		PayloadBytes:  uint64(len(raw.Value)),
		Truncated:     len(raw.Key) > 64*1024 || len(raw.Value) > 64*1024,
		ErrorCode:     failed.Code,
		ErrorMessage:  string(message),
		Attempts:      failed.Attempts,
		Status:        "OPEN",
	}
	return row, nil
}

// matchesRaw 核对同一 Kafka 位置的不可变原文，保留首次隔离详情和人工处理状态。
func (row FailedEvent) matchesRaw(raw *kgo.Record) bool {
	keyHash := sha256.Sum256(raw.Key)
	payloadHash := sha256.Sum256(raw.Value)
	return row.KeyBytes == uint64(len(raw.Key)) && row.PayloadBytes == uint64(len(raw.Value)) &&
		row.KeyHash == hex.EncodeToString(keyHash[:]) && row.PayloadHash == hex.EncodeToString(payloadHash[:]) &&
		bytes.Equal(row.RawKey, raw.Key[:min(len(raw.Key), 64*1024)]) && bytes.Equal(row.RawPayload, raw.Value[:min(len(raw.Value), 64*1024)])
}

// retainRaw 对异常输入也限制存储量；超长值另存原长度和完整哈希，不伪称保留了完整正文。
func retainRaw(raw []byte) []byte {
	return append([]byte{}, raw[:min(len(raw), 64*1024)]...)
}
