package danmaku

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/TZ196/LiveStream_Go/backend/internal/database"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// 每个输入保留原 Kafka 位置。解码失败的记录也必须随同批正常消息一起提交或回滚。
type batchMessage struct {
	raw     *kgo.Record
	decoded Record
	row     Message
	invalid error
}

type batchOutcome struct {
	persisted   []Record
	quarantined []FailedEvent
}

var errQuarantineWrite = errors.New("批量保存弹幕隔离记录失败")

// 已保存的请求以及用户、场次外键按集合读取，避免为了定位一条坏消息逐条访问数据库。
type batchHistory struct {
	byEvent        map[string]Event
	byRequest      map[[2]string]Event
	users          map[string]bool
	roomsBySession map[string]string
}

func readBatchHistory(tx *gorm.DB, items []batchMessage) (batchHistory, error) {
	history := batchHistory{byEvent: make(map[string]Event), byRequest: make(map[[2]string]Event),
		users: make(map[string]bool), roomsBySession: make(map[string]string)}
	var ids, users, sessions []string
	var requests [][]any
	for _, item := range items {
		if item.invalid != nil {
			continue
		}
		e := item.decoded.Event
		ids = append(ids, e.EventID)
		requests = append(requests, []any{e.UserID, e.RequestID})
		users = append(users, e.UserID)
		sessions = append(sessions, e.SessionID)
	}
	if len(ids) == 0 {
		return history, nil
	}
	var saved []Message
	if err := tx.Where("event_id IN ? OR (user_id,request_id) IN ?", ids, requests).Find(&saved).Error; err != nil {
		return history, err
	}
	for _, row := range saved {
		e := row.Event()
		history.byEvent[e.EventID] = e
		history.byRequest[[2]string{e.UserID, e.RequestID}] = e
	}
	var found []string
	if err := tx.Table("users").Where("id IN ?", users).Pluck("id", &found).Error; err != nil {
		return history, err
	}
	for _, user := range found {
		history.users[user] = true
	}
	var pairs []struct{ ID, RoomID string }
	if err := tx.Table("live_sessions").Select("id,room_id").Where("id IN ?", sessions).Scan(&pairs).Error; err != nil {
		return history, err
	}
	for _, pair := range pairs {
		history.roomsBySession[pair.ID] = pair.RoomID
	}
	return history, nil
}

// add 判断业务身份，记录本批首次出现的有效事件，让批内重发与历史重放走相同核对。
func (history *batchHistory) add(event Event) (bool, error) {
	key := [2]string{event.UserID, event.RequestID}
	old, hasEvent := history.byEvent[event.EventID]
	request, hasRequest := history.byRequest[key]
	if hasEvent || hasRequest {
		if old != event || request != event {
			return false, ErrConflict
		}
		return false, nil
	}
	if !history.users[event.UserID] || history.roomsBySession[event.SessionID] != event.RoomID {
		return false, fmt.Errorf("%w: 用户或房间场次外键不存在", ErrInvalidEvent)
	}
	history.byEvent[event.EventID], history.byRequest[key] = event, event
	return true, nil
}

// messageRow 接收已通过 Kafka 身份、编号和内容校验的事件，另核对 V9 表的存储范围。
func messageRow(event Event) (Message, error) {
	for _, ch := range event.Payload.Username {
		if ch >= utf8.RuneSelf {
			return Message{}, fmt.Errorf("%w: 用户名快照超出 ASCII 范围", ErrInvalidEvent)
		}
	}
	createdAt := time.UnixMilli(event.Timestamp).UTC()
	if createdAt.Year() < 1000 || createdAt.Year() > 9999 {
		return Message{}, fmt.Errorf("%w: 事件时间超出 MySQL 范围", ErrInvalidEvent)
	}
	var receivedAt *time.Time
	if event.ServerReceivedAt > 0 {
		received := time.UnixMilli(event.ServerReceivedAt).UTC()
		receivedAt = &received
	}
	user, userErr := strconv.ParseUint(event.UserID, 10, 64)
	room, roomErr := strconv.ParseUint(event.RoomID, 10, 64)
	session, sessionErr := strconv.ParseUint(event.SessionID, 10, 64)
	if userErr != nil || roomErr != nil || sessionErr != nil {
		return Message{}, fmt.Errorf("%w: 用户、房间或场次编号无效", ErrInvalidEvent)
	}
	return Message{EventID: event.EventID, RequestID: event.RequestID, RequestHash: event.RequestHash,
		UserID: user, RoomID: room, SessionID: session, Username: event.Payload.Username, Content: event.Payload.Content,
		ModerationVersion: event.ModerationVersion, CreatedAt: createdAt, ServerReceivedAt: receivedAt}, nil
}

// PersistBatch 在一个事务内提交正常明细、已确认的异常与各分区检查点。
func (repository *Repository) PersistBatch(ctx context.Context, topicID string, raw []*kgo.Record, attempt int) (batchOutcome, error) {
	if len(raw) == 0 {
		return batchOutcome{}, nil
	}
	if !database.ValidTopicID(topicID) || attempt < 1 || attempt > 3 {
		return batchOutcome{}, ErrBlocked
	}
	positions := make(map[int32]int64)
	var sources [][]any
	items := make([]batchMessage, 0, len(raw))
	for _, r := range raw {
		if !database.ValidKafkaPosition(r) || r.Topic != Topic || r.Offset < positions[r.Partition] {
			return batchOutcome{}, ErrBlocked
		}
		positions[r.Partition] = r.Offset + 1
		sources = append(sources, []any{r.Partition, r.Offset})
		decoded, err := DecodeRecord(r, topicID)
		item := batchMessage{raw: r, decoded: decoded, invalid: err}
		if err == nil {
			item.row, item.invalid = messageRow(decoded.Event)
		}
		items = append(items, item)
	}
	var outcome batchOutcome
	err := repository.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 已隔离位置按原文幂等，人工处置或外键后来补齐都不能将其重新写成正常弹幕。
		type sourcePosition struct {
			partition int32
			offset    int64
		}
		var previouslyFailed []FailedEvent
		if err := tx.Where("consumer_group=? AND topic_id=? AND (partition_id,record_offset) IN ?", PersistenceGroup, topicID, sources).Find(&previouslyFailed).Error; err != nil {
			return err
		}
		previous := make(map[sourcePosition]FailedEvent, len(previouslyFailed))
		for _, row := range previouslyFailed {
			previous[sourcePosition{row.PartitionID, row.RecordOffset}] = row
		}
		history, err := readBatchHistory(tx, items)
		if err != nil {
			return err
		}
		var rows []Message
		for _, item := range items {
			r := item.raw
			if prior, ok := previous[sourcePosition{r.Partition, r.Offset}]; ok {
				if !prior.MatchesRaw(r) {
					return fmt.Errorf("%w: 已隔离位置原文改变，分区 %d 位移 %d", ErrBlocked, r.Partition, r.Offset)
				}
				continue
			}
			cause := item.invalid
			var fresh bool
			if cause == nil {
				fresh, cause = history.add(item.decoded.Event)
			}
			if cause == nil {
				if fresh {
					rows = append(rows, item.row)
				}
				outcome.persisted = append(outcome.persisted, item.decoded)
				continue
			}
			if attempt < 3 {
				return fmt.Errorf("弹幕待复核，分区 %d 位移 %d: %w", r.Partition, r.Offset, cause)
			}
			code := "INVALID_EVENT"
			if item.invalid == nil && errors.Is(cause, ErrConflict) {
				code = "EVENT_CONFLICT"
			}
			failed, err := newFailedEvent(FailedRecord{Raw: r, TopicID: topicID, Group: PersistenceGroup, Code: code, Cause: cause, Attempts: attempt})
			if err != nil {
				return err
			}
			outcome.quarantined = append(outcome.quarantined, failed)
		}
		if len(rows) > 0 {
			if err := tx.Create(&rows).Error; err != nil {
				return fmt.Errorf("批量写弹幕明细: %w", err)
			}
		}
		if len(outcome.quarantined) > 0 {
			if err := tx.Create(&outcome.quarantined).Error; err != nil {
				return fmt.Errorf("%w: %w", errQuarantineWrite, err)
			}
		}
		return advanceCheckpoints(tx, topicID, positions)
	})
	if err != nil {
		return batchOutcome{}, err
	}
	return outcome, nil
}
