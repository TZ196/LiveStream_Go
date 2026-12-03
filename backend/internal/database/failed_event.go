package database

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

// FailedEvent 保存有明确 Kafka 来源的永久异常及人工处置状态。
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

// ValidKafkaPosition 检查可持久化的分区、位移和下一条位置。
func ValidKafkaPosition(raw *kgo.Record) bool {
	return raw != nil && raw.Partition >= 0 && raw.Partition < 16 && raw.Offset >= 0 && raw.Offset < 1<<63-1
}

// ValidTopicID 检查 Kafka 元数据中的非空 Topic UUID。
func ValidTopicID(id string) bool {
	topic, err := uuid.Parse(id)
	return err == nil && topic != uuid.Nil && topic.String() == id
}

// NewFailedEvent 在业务已判定永久错误后保存有界原文、完整哈希及来源。
func NewFailedEvent(raw *kgo.Record, topicID, group, code string, cause error, attempts int) (FailedEvent, error) {
	if !ValidKafkaPosition(raw) || !ValidTopicID(topicID) || cause == nil || attempts < 1 || attempts > 3 {
		return FailedEvent{}, errors.New("异常来源、原因或尝试次数无效")
	}
	danmaku := raw.Topic == "live.danmaku" && (group == "danmaku-persistence" || group == "danmaku-realtime")
	likes := raw.Topic == "live.events" && group == "live-persistence"
	if (!danmaku && !likes) || (code != "INVALID_EVENT" && code != "EVENT_CONFLICT") {
		return FailedEvent{}, errors.New("消费组、Topic 或异常分类无效")
	}
	keyHash := sha256.Sum256(raw.Key)
	payloadHash := sha256.Sum256(raw.Value)
	message := []rune(strings.ToValidUTF8(cause.Error(), "�"))
	if len(message) > 512 {
		message = message[:512]
	}
	row := FailedEvent{
		ConsumerGroup: group,
		TopicID:       topicID,
		PartitionID:   raw.Partition,
		RecordOffset:  raw.Offset,
		RawKey:        retainRaw(raw.Key),
		RawPayload:    retainRaw(raw.Value),
		KeyHash:       hex.EncodeToString(keyHash[:]),
		PayloadHash:   hex.EncodeToString(payloadHash[:]),
		KeyBytes:      uint64(len(raw.Key)),
		PayloadBytes:  uint64(len(raw.Value)),
		Truncated:     len(raw.Key) > 64*1024 || len(raw.Value) > 64*1024,
		ErrorCode:     code,
		ErrorMessage:  string(message),
		Attempts:      attempts,
		Status:        "OPEN",
	}
	return row, nil
}

// MatchesRaw 核对同一 Kafka 位置的不可变原文，保留首次隔离详情和人工处理状态。
func (row FailedEvent) MatchesRaw(raw *kgo.Record) bool {
	if raw == nil || row.Truncated != (len(raw.Key) > 64*1024 || len(raw.Value) > 64*1024) {
		return false
	}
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
