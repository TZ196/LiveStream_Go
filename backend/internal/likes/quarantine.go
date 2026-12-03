package likes

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

const persistenceGroup = "live-persistence"

type sourcePosition struct {
	partition int32
	offset    int64
}

// failedLike 查找 Worker 对这个 Kafka 位置已提交的裁定。相同位置原文必须可核对。
func failedLike(tx *gorm.DB, topicID string, raw *kgo.Record) (database.FailedEvent, bool, error) {
	var row database.FailedEvent
	err := tx.Where("consumer_group=? AND topic_id=? AND partition_id=? AND record_offset=?", persistenceGroup, topicID, raw.Partition, raw.Offset).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, false, nil
	}
	if err != nil {
		return row, false, err
	}
	if !row.MatchesRaw(raw) {
		return row, false, fmt.Errorf("%w: 点赞隔离位置的原文改变", ErrRecoveryBlocked)
	}
	return row, true, nil
}

// verifyFailedLike 重放或重建只能认可可复核的异常，冲突须有相同身份的有效原始点赞。
func verifyFailedLike(tx *gorm.DB, row database.FailedEvent) (likeIdentity, error) {
	var saved likeIdentity
	raw := &kgo.Record{Topic: "live.events", Partition: row.PartitionID, Offset: row.RecordOffset, Key: row.RawKey, Value: row.RawPayload}
	if !database.ValidKafkaPosition(raw) || !database.ValidTopicID(row.TopicID) || row.ConsumerGroup != persistenceGroup {
		return saved, ErrRecoveryBlocked
	}
	if row.Truncated {
		// 无法用截断原文重算完整哈希。仅接受长度本身就证明违反输入约束的格式错误。
		if row.ErrorCode != "INVALID_EVENT" || row.KeyBytes <= 65536 && row.PayloadBytes <= 65536 ||
			uint64(len(row.RawKey)) != min(row.KeyBytes, 65536) || uint64(len(row.RawPayload)) != min(row.PayloadBytes, 65536) {
			return saved, ErrRecoveryBlocked
		}
		return saved, nil
	}
	if !row.MatchesRaw(raw) {
		return saved, ErrRecoveryBlocked
	}
	input, err := DecodeLikeRecord(raw, row.TopicID)
	switch row.ErrorCode {
	case "INVALID_EVENT":
		if err == nil {
			return saved, ErrRecoveryBlocked
		}
	case "EVENT_CONFLICT":
		if err != nil {
			return saved, ErrRecoveryBlocked
		}
		var found bool
		saved, found, err = findSavedLike(tx, input.Event)
		if err != nil {
			return saved, err
		}
		if !found || saved.RequestHash == input.Event.RequestHash {
			return saved, ErrRecoveryBlocked
		}
	default:
		return saved, ErrRecoveryBlocked
	}
	return saved, nil
}

// validateFailedHistory 按分区分页核对；错误 Topic、越过检查点或无法解释的隔离均阻止投影切换。
func (repository *PersistenceRepository) validateFailedHistory(ctx context.Context, topicID string, positions map[int32]int64) error {
	tx := repository.db.WithContext(ctx)
	var wrong bool
	if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM failed_events WHERE consumer_group=? AND (topic_id<>? OR partition_id NOT BETWEEN 0 AND 15))", persistenceGroup, topicID).Scan(&wrong).Error; err != nil {
		return err
	}
	if wrong {
		return ErrRecoveryBlocked
	}
	for part := int32(0); part < 16; part++ {
		after := int64(-1)
		for {
			var rows []database.FailedEvent
			err := tx.Where("consumer_group=? AND topic_id=? AND partition_id=? AND record_offset>?", persistenceGroup, topicID, part, after).
				Order("record_offset").Limit(64).Find(&rows).Error
			if err != nil {
				return err
			}
			for _, row := range rows {
				if row.RecordOffset >= positions[part] {
					return ErrRecoveryBlocked
				}
				if _, err := verifyFailedLike(tx, row); err != nil {
					return err
				}
				after = row.RecordOffset
			}
			if len(rows) < 64 {
				break
			}
		}
	}
	return nil
}

// confirmedQuarantine 只接受持久化组已提交的同一条原始消息，不能用别的分区或位移代替。
func (repository *PersistenceRepository) confirmedQuarantine(ctx context.Context, projection *ProjectionRepository, raw *kgo.Record) (bool, error) {
	tx := repository.db.WithContext(ctx)
	row, found, err := failedLike(tx, projection.topicID, raw)
	if err != nil || !found {
		return false, err
	}
	canonical, err := verifyFailedLike(tx, row)
	if err != nil {
		return false, err
	}
	if canonical.EventID != "" {
		keys := []string{
			projection.requestPrefix() + canonical.EventID,
			"ls:v1:projection:" + projection.epoch + ":processed:" + canonical.EventID,
		}
		marks, err := projection.client.MGet(ctx, keys...).Result()
		if err != nil {
			return false, err
		}
		expected := canonical.UserID + ":" + canonical.RequestHash
		if marks[0] != nil && marks[0] != expected {
			return false, fmt.Errorf("%w: 点赞登记与隔离所依据的原始记录不一致", ErrRecoveryBlocked)
		}
		if marks[1] != nil && marks[1] != expected {
			return false, fmt.Errorf("%w: 实时计数与隔离所依据的原始记录不一致", ErrProjectionRecovery)
		}
	}
	return true, nil
}

// ShouldProject 对入口已登记的正常事件直接放行。旧版本的消息由 Worker 已落库的裁定确定。
// 只有异常位置已可靠隔离才允许实时组单独推进位移；等待期间其他成员仍可处理分区。
func (initializer *ProjectionInitializer) ShouldProject(ctx context.Context, record ConsumedLike) (bool, error) {
	projection := initializer.projection
	if record.Source == nil || record.TopicID != projection.topicID {
		return false, ErrRecoveryBlocked
	}
	bound := ""
	if record.DecodeError == nil {
		var err error
		bound, err = projection.client.Get(ctx, projection.requestPrefix()+record.Event.EventID).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return false, err
		}
		if err == nil && bound == likeFingerprint(record.Event) {
			return true, nil
		}
	}
	repository := NewPersistenceRepository(initializer.db)
	for {
		isolated, err := repository.confirmedQuarantine(ctx, projection, record.Source)
		if err != nil {
			return false, err
		}
		if isolated {
			return false, projection.advanceIsolated(ctx, record)
		}
		if record.DecodeError == nil {
			saved, found, err := findSavedLike(initializer.db.WithContext(ctx), record.Event)
			if err != nil {
				return false, err
			}
			if found && saved.RequestHash == record.Event.RequestHash && saved.RoomID == record.Event.RoomID && saved.SessionID == record.Event.SessionID {
				if bound != "" && bound != likeFingerprint(record.Event) {
					return false, fmt.Errorf("%w: 入口登记与已持久化点赞不一致", ErrRecoveryBlocked)
				}
				return true, nil
			}
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}
