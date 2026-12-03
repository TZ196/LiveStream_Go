package danmaku

import (
	"context"
	"errors"

	"github.com/TZ196/LiveStream_Go/backend/internal/database"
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

// FailedEvent 使用 V8 已有的隔离表。
type FailedEvent = database.FailedEvent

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
		if !existing.MatchesRaw(failed.Raw) {
			return ErrBlocked
		}
		return nil
	})
}

func newFailedEvent(failed FailedRecord) (FailedEvent, error) {
	return database.NewFailedEvent(failed.Raw, failed.TopicID, failed.Group, failed.Code, failed.Cause, failed.Attempts)
}
