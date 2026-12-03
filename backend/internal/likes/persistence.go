package likes

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// PersistenceRepository 保存点赞事件和分区检查点。
type PersistenceRepository struct{ db *gorm.DB }

// NewPersistenceRepository 使用现有 GORM 连接池创建持久化仓库。
func NewPersistenceRepository(db *gorm.DB) *PersistenceRepository {
	return &PersistenceRepository{db: db}
}

// likeIdentity 只比较会影响业务效果的冻结字段。旧版单赞与新版 count=1 共享指纹。
type likeIdentity struct {
	EventID, RequestID, RequestHash, EventType string
	UserID, RoomID, SessionID                  string
}

// ValidatePersistenceStartup 核对数据库检查点与 Kafka 位移，防止以错误 Topic 继续消费。
func (repository *PersistenceRepository) ValidatePersistenceStartup(ctx context.Context, topicID string, committed map[int32]int64) error {
	return repository.validateCheckpoints(ctx, topicID, committed, false)
}

// validateCheckpoints 按 Topic 身份和分区核对数据库检查点与 Kafka 已提交位置。
func (repository *PersistenceRepository) validateCheckpoints(ctx context.Context, topicID string, committed map[int32]int64, atLogEnd bool) error {
	// rows 接收数据库保存的 Topic 身份和各分区处理位置。
	var rows []struct {
		TopicID     string
		PartitionID int32
		NextOffset  int64
	}
	if err := repository.db.WithContext(ctx).Table("worker_checkpoints").Select("topic_id,partition_id,next_offset").Where("consumer_group = ?", "live-persistence").Find(&rows).Error; err != nil {
		return err
	}
	checkpoints := make(map[int32]int64, len(rows))
	for _, row := range rows {
		if row.TopicID != topicID {
			return errors.New("持久化 Topic 身份改变，需要恢复")
		}
		checkpoints[row.PartitionID] = row.NextOffset
	}
	for partition, offset := range committed {
		checkpoint, exists := checkpoints[partition]
		if !exists {
			if offset > 0 {
				return fmt.Errorf("分区 %d 数据库检查点丢失", partition)
			}
			continue
		}
		if offset < 0 {
			return fmt.Errorf("分区 %d Kafka 位移丢失", partition)
		}
		if atLogEnd && checkpoint > offset {
			return fmt.Errorf("分区 %d 数据库检查点超出补建屏障", partition)
		}
		if checkpoint < offset {
			return fmt.Errorf("分区 %d 数据库检查点落后于 Kafka", partition)
		}
	}
	return nil
}

// projectionState 映射当前生效的点赞投影版本及其对应的 Topic 身份。
type projectionState struct {
	ID      uint8 `gorm:"primaryKey"`
	Epoch   string
	TopicID string
}

// TableName 指定生效投影记录使用 projection_state 表。
func (projectionState) TableName() string { return "projection_state" }

// ProjectionEpoch 首次兼容现有配置，以后以数据库中成功启用的代次为准。
func (repository *PersistenceRepository) ProjectionEpoch(ctx context.Context, fallback, topicID string) (string, error) {
	state := projectionState{ID: 1, Epoch: fallback, TopicID: topicID}
	if err := repository.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&state).Error; err != nil {
		return "", err
	}
	if err := repository.db.WithContext(ctx).First(&state, 1).Error; err != nil {
		return "", err
	}
	id, err := uuid.Parse(state.Epoch)
	if err != nil || id.String() != state.Epoch || state.TopicID != topicID {
		return "", fmt.Errorf("%w: 有效投影代次或 Topic 身份不匹配", ErrRecoveryBlocked)
	}
	return state.Epoch, nil
}

// saveProjectionEpoch 按预期旧版本条件更新生效投影，防止覆盖其他恢复操作的结果。
func (repository *PersistenceRepository) saveProjectionEpoch(ctx context.Context, previous, next, topicID string) error {
	result := repository.db.WithContext(ctx).Model(&projectionState{}).
		Where("id = 1 AND epoch = ? AND topic_id = ?", previous, topicID).Update("epoch", next)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("%w: 有效投影代次被其他进程改变", ErrRecoveryBlocked)
	}
	return nil
}

// checkpoints 读取指定 Topic 下点赞持久化组逐分区的数据库处理位置。
func (repository *PersistenceRepository) checkpoints(ctx context.Context, topicID string) (map[int32]int64, error) {
	// rows 读取指定 Topic 的分区检查点，转换成按分区索引的恢复依据。
	var rows []struct {
		TopicID     string
		PartitionID int32
		NextOffset  int64
	}
	err := repository.db.WithContext(ctx).Table("worker_checkpoints").Where("consumer_group = ?", "live-persistence").Find(&rows).Error
	if err != nil {
		return nil, err
	}
	answer := make(map[int32]int64)
	for _, row := range rows {
		if row.TopicID != topicID || row.PartitionID < 0 || row.PartitionID >= 16 || row.NextOffset < 0 {
			return nil, fmt.Errorf("%w: MySQL 检查点身份或位置无效", ErrRecoveryBlocked)
		}
		answer[row.PartitionID] = row.NextOffset
	}
	return answer, nil
}

// validateRecoveryHistory 同时检查两个方向，不能只比较总行数或认为有表就代表完整。
func (repository *PersistenceRepository) validateRecoveryHistory(ctx context.Context) error {
	var invalid bool
	query := `SELECT EXISTS (
        SELECT 1 FROM consumer_inbox i LEFT JOIN interaction_events e ON e.event_id = i.event_id
        WHERE e.event_id IS NULL OR i.event_type <> 'LIKE_CLICKED' OR e.event_type <> i.event_type
           OR e.user_id <> i.user_id OR e.room_id <> i.room_id OR e.session_id <> i.session_id
    ) OR EXISTS (
        SELECT 1 FROM interaction_events e LEFT JOIN consumer_inbox i ON i.event_id = e.event_id
        WHERE i.event_id IS NULL
    ) OR EXISTS (
        SELECT event_id FROM interaction_events GROUP BY event_id HAVING COUNT(*) > 1
    )`
	if err := repository.db.WithContext(ctx).Raw(query).Scan(&invalid).Error; err != nil {
		return err
	}
	if invalid {
		return fmt.Errorf("%w: 点赞明细与去重记录不完整或不一致", ErrRecoveryBlocked)
	}
	return nil
}

// recoveryEvent 汇合已保存的冻结事件、业务明细与点击数，供重建逐项验证。
type recoveryEvent struct {
	EventID       string
	RequestID     string
	RequestHash   string
	UserID        uint64
	RoomID        uint64
	SessionID     uint64
	EventTime     time.Time
	EventJSON     string
	ClickCount    int64
	DetailMatches bool
}

// savedLikes 同时读取冻结的请求和对应明细。缺明细的 Inbox 也要返回，交给核对逻辑阻断。
func savedLikes(tx *gorm.DB) *gorm.DB {
	return tx.Table("consumer_inbox AS i").
		Joins("LEFT JOIN interaction_events AS e ON e.event_id=i.event_id").
		Select(`i.event_id,i.request_id,i.request_hash,i.user_id,i.room_id,i.session_id,i.event_time,i.event_json,
           COALESCE(e.click_count,0) AS click_count,
           COALESCE(i.event_type='LIKE_CLICKED' AND e.event_type=i.event_type AND e.room_id=i.room_id
               AND e.session_id=i.session_id AND e.user_id=i.user_id,0) AS detail_matches`)
}

// identity 只有冻结事件、去重表和实际计入的点击数一致，才可作为裁定另一条记录的依据。
func (row recoveryEvent) identity() (likeIdentity, error) {
	if !row.DetailMatches || len(row.EventJSON) > 64*1024 {
		return likeIdentity{}, fmt.Errorf("%w: 已保存的点赞缺少可信明细", ErrRecoveryBlocked)
	}
	user, room, session := strconv.FormatUint(row.UserID, 10), strconv.FormatUint(row.RoomID, 10), strconv.FormatUint(row.SessionID, 10)
	raw := &kgo.Record{Topic: "live.events", Key: []byte(room + ":" + row.EventID), Value: []byte(row.EventJSON)}
	decoded, err := DecodeLikeRecord(raw, "history-validation")
	event := decoded.Event
	if err != nil || event.EventID != row.EventID || event.RequestID != row.RequestID || event.RequestHash != row.RequestHash ||
		event.UserID != user || event.RoomID != room || event.SessionID != session || !time.UnixMilli(event.Timestamp).Equal(row.EventTime) || event.ClickCount() != row.ClickCount {
		return likeIdentity{}, fmt.Errorf("%w: 已保存的事件身份、指纹或点击数不一致", ErrRecoveryBlocked)
	}
	return identityOf(event), nil
}

func identityOf(event LikeEvent) likeIdentity {
	return likeIdentity{EventID: event.EventID, RequestID: event.RequestID, RequestHash: event.RequestHash, EventType: event.EventType,
		UserID: event.UserID, RoomID: event.RoomID, SessionID: event.SessionID}
}

// recoveryEvents 每页最多读取 256 条，与 Worker 冲突裁定使用相同的完整性检查。
func (repository *PersistenceRepository) recoveryEvents(ctx context.Context, after string) ([]recoveryEvent, error) {
	var rows []recoveryEvent
	if err := savedLikes(repository.db.WithContext(ctx)).Where("i.event_id>?", after).Order("i.event_id").Limit(256).Scan(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		if _, err := row.identity(); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// recoverySessions 从场次表读取，零赞和已结束场次也参加恢复。
func (repository *PersistenceRepository) recoverySessions(ctx context.Context, after uint64) ([]projectionSession, error) {
	var sessions []projectionSession
	err := repository.db.WithContext(ctx).Table("live_sessions").Select("id AS session_id,room_id").
		Where("id > ?", after).Order("id").Limit(256).Scan(&sessions).Error
	return sessions, err
}

// recoveryCount 保存一个场次中某个用户的持久化累计点击数。
type recoveryCount struct {
	UserID uint64
	Clicks int64
}

// recoveryCounts 按用户编号分批汇总指定场次的点击数，供完整投影重建。
func (repository *PersistenceRepository) recoveryCounts(ctx context.Context, sessionID, after uint64) ([]recoveryCount, error) {
	var counts []recoveryCount
	err := repository.db.WithContext(ctx).Table("interaction_events").Select("user_id,SUM(click_count) AS clicks").
		Where("session_id = ? AND user_id > ?", sessionID, after).Group("user_id").Order("user_id").Limit(256).Scan(&counts).Error
	return counts, err
}
