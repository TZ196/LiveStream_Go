package likes

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

type likeInput struct {
	raw       *kgo.Record
	record    ConsumedLike
	decodeErr error
}

type likeBatch struct {
	inputs            []likeInput
	positions         map[int32]int64
	sources, requests [][]any
	eventIDs          []string
}

func readLikeBatch(topicID string, records []*kgo.Record) (likeBatch, error) {
	batch := likeBatch{positions: make(map[int32]int64)}
	for _, raw := range records {
		if !database.ValidKafkaPosition(raw) || raw.Topic != "live.events" || raw.Offset < batch.positions[raw.Partition] {
			return likeBatch{}, ErrRecoveryBlocked
		}
		batch.positions[raw.Partition] = raw.Offset + 1
		batch.sources = append(batch.sources, []any{raw.Partition, raw.Offset})
		record, err := DecodeLikeRecord(raw, topicID)
		batch.inputs = append(batch.inputs, likeInput{raw: raw, record: record, decodeErr: err})
		if err == nil {
			batch.eventIDs = append(batch.eventIDs, record.Event.EventID)
			batch.requests = append(batch.requests, []any{record.Event.UserID, record.Event.RequestID})
		}
	}
	return batch, nil
}

// 两个唯一键必须同时指向同一份完整明细，才有依据判断是重试还是改了内容。
type likeOrigins struct {
	byEvent   map[string]likeIdentity
	byRequest map[[2]string]likeIdentity
}

func (origins likeOrigins) remember(id likeIdentity) {
	origins.byEvent[id.EventID] = id
	origins.byRequest[[2]string{id.UserID, id.RequestID}] = id
}

func loadLikeOrigins(tx *gorm.DB, batch likeBatch) (likeOrigins, error) {
	origins := likeOrigins{byEvent: make(map[string]likeIdentity), byRequest: make(map[[2]string]likeIdentity)}
	if len(batch.eventIDs) == 0 {
		return origins, nil
	}
	var saved []recoveryEvent
	if err := savedLikes(tx).Where("i.event_id IN ? OR (i.user_id,i.request_id) IN ?", batch.eventIDs, batch.requests).Scan(&saved).Error; err != nil {
		return origins, err
	}
	for _, row := range saved {
		id, err := row.identity()
		if err != nil {
			return origins, err
		}
		origins.remember(id)
	}
	return origins, nil
}

// compare 返回这是否是首次有效的点赞。只有已知原版且指纹不同才可隔离。
func (origins likeOrigins) compare(id likeIdentity) (bool, error) {
	byEvent, hasEvent := origins.byEvent[id.EventID]
	byRequest, hasRequest := origins.byRequest[[2]string{id.UserID, id.RequestID}]
	if !hasEvent && !hasRequest {
		return true, nil
	}
	if !hasEvent || !hasRequest || byEvent != byRequest {
		return false, fmt.Errorf("%w: 点赞的两项唯一身份不一致", ErrRecoveryBlocked)
	}
	if byEvent == id {
		return false, nil
	}
	if byEvent.RequestHash == id.RequestHash {
		return false, fmt.Errorf("%w: 点赞明细与指纹不一致", ErrRecoveryBlocked)
	}
	return false, ErrRequestConflict
}

// 重放已隔离的位置只认数据库原有明细，不能用本批还没落库的候选事件补成证明。
func (batch likeBatch) previousFailures(tx *gorm.DB, topicID string, saved likeOrigins) (map[sourcePosition]database.FailedEvent, error) {
	var rows []database.FailedEvent
	if err := tx.Where("consumer_group=? AND topic_id=? AND (partition_id,record_offset) IN ?", persistenceGroup, topicID, batch.sources).Find(&rows).Error; err != nil {
		return nil, err
	}
	previous := make(map[sourcePosition]database.FailedEvent, len(rows))
	for _, row := range rows {
		previous[sourcePosition{row.PartitionID, row.RecordOffset}] = row
	}
	if len(rows) == 0 {
		return previous, nil
	}
	for _, item := range batch.inputs {
		raw := item.raw
		row, ok := previous[sourcePosition{raw.Partition, raw.Offset}]
		if !ok {
			continue
		}
		if !row.MatchesRaw(raw) {
			return nil, fmt.Errorf("%w: 点赞隔离位置原文改变，分区 %d 位移 %d", ErrRecoveryBlocked, raw.Partition, raw.Offset)
		}
		if row.ErrorCode == "INVALID_EVENT" && item.decodeErr != nil {
			continue
		}
		if row.ErrorCode == "EVENT_CONFLICT" && item.decodeErr == nil {
			_, err := saved.compare(identityOf(item.record.Event))
			if errors.Is(err, ErrRequestConflict) {
				continue
			}
		}
		return nil, fmt.Errorf("%w: 已隔离点赞缺少原始裁定依据", ErrRecoveryBlocked)
	}
	return previous, nil
}

// PersistLikeBatch 将有效明细、确定的永久异常和所有分区检查点一起提交。
func (repository *PersistenceRepository) PersistLikeBatch(ctx context.Context, topicID string, records []*kgo.Record, attempt int) ([]database.FailedEvent, error) {
	if len(records) == 0 {
		return nil, nil
	}
	if !database.ValidTopicID(topicID) || attempt < 1 || attempt > 3 {
		return nil, ErrRecoveryBlocked
	}
	batch, err := readLikeBatch(topicID, records)
	if err != nil {
		return nil, err
	}
	var failed []database.FailedEvent
	err = repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		origins, err := loadLikeOrigins(tx, batch)
		if err != nil {
			return err
		}
		previous, err := batch.previousFailures(tx, topicID, origins)
		if err != nil {
			return err
		}
		var fresh []ConsumedLike
		for _, item := range batch.inputs {
			raw := item.raw
			if _, ok := previous[sourcePosition{raw.Partition, raw.Offset}]; ok {
				continue
			}
			cause, code := item.decodeErr, "INVALID_EVENT"
			if cause == nil {
				id := identityOf(item.record.Event)
				first, err := origins.compare(id)
				if first {
					origins.remember(id)
					fresh = append(fresh, item.record)
				}
				if err == nil {
					continue
				}
				if !errors.Is(err, ErrRequestConflict) {
					return err
				}
				cause, code = err, "EVENT_CONFLICT"
			}
			if attempt < 3 {
				return fmt.Errorf("复核异常点赞，分区 %d 位移 %d: %w", raw.Partition, raw.Offset, cause)
			}
			row, err := database.NewFailedEvent(raw, topicID, persistenceGroup, code, cause, attempt)
			if err != nil {
				return err
			}
			failed = append(failed, row)
		}
		if len(fresh) > 0 {
			if err := insertLikes(tx, fresh); err != nil {
				return err
			}
		}
		if len(failed) > 0 {
			if err := tx.Create(&failed).Error; err != nil {
				return fmt.Errorf("批量写点赞隔离: %w", err)
			}
		}
		return advanceLikeCheckpoints(tx, topicID, batch.positions)
	})
	if err != nil {
		return nil, err
	}
	return failed, nil
}

// insertLikes 对新增事件各执行一次多行 INSERT。并发唯一键竞争会回滚整个事务，重试时重新核对。
func insertLikes(tx *gorm.DB, records []ConsumedLike) error {
	inboxSlots := make([]string, 0, len(records))
	eventSlots := make([]string, 0, len(records))
	inboxValues := make([]any, 0, len(records)*9)
	eventValues := make([]any, 0, len(records)*7)
	for _, record := range records {
		event := record.Event
		at := time.UnixMilli(event.Timestamp).UTC()
		inboxSlots = append(inboxSlots, "(?,?,?,?,?,?,?,?,?)")
		inboxValues = append(inboxValues, event.EventID, event.RequestID, event.RequestHash, event.EventType, event.UserID, event.RoomID, event.SessionID, at, string(record.RawJSON))
		eventSlots = append(eventSlots, "(?,?,?,?,?,?,?)")
		eventValues = append(eventValues, event.EventID, event.RoomID, event.SessionID, event.UserID, event.EventType, at, event.ClickCount())
	}
	inboxSQL := "INSERT INTO consumer_inbox (event_id,request_id,request_hash,event_type,user_id,room_id,session_id,event_time,event_json) VALUES " + strings.Join(inboxSlots, ",")
	if err := tx.Exec(inboxSQL, inboxValues...).Error; err != nil {
		return fmt.Errorf("批量写点赞去重记录: %w", err)
	}
	eventSQL := "INSERT INTO interaction_events (event_id,room_id,session_id,user_id,event_type,created_at,click_count) VALUES " + strings.Join(eventSlots, ",")
	if err := tx.Exec(eventSQL, eventValues...).Error; err != nil {
		return fmt.Errorf("批量写点赞明细: %w", err)
	}
	return nil
}

// advanceLikeCheckpoints 在业务事务内一次推进各分区位置；固定分区顺序减少锁顺序冲突。
func advanceLikeCheckpoints(tx *gorm.DB, topicID string, positions map[int32]int64) error {
	partitions := make([]int32, 0, len(positions))
	for partition := range positions {
		partitions = append(partitions, partition)
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
	slots := make([]string, 0, len(partitions))
	values := make([]any, 0, len(partitions)*4)
	for _, partition := range partitions {
		slots = append(slots, "(?,?,?,?)")
		values = append(values, "live-persistence", topicID, partition, positions[partition])
	}
	query := "INSERT INTO worker_checkpoints (consumer_group,topic_id,partition_id,next_offset) VALUES " + strings.Join(slots, ",") +
		" ON DUPLICATE KEY UPDATE next_offset=GREATEST(next_offset,VALUES(next_offset))"
	return tx.Exec(query, values...).Error
}
