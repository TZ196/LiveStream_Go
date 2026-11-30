package danmaku

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// RecentRecovery 从已有持久化数据重建缓存。并发请求通过 Redis 锁合并。
type RecentRecovery struct {
	store      *RecentStore
	repository *Repository
	brokers    []string
	slots      chan struct{}
	ctx        context.Context
	mu         sync.Mutex
	stopped    bool
	running    map[string]bool
	wg         sync.WaitGroup
	closeOnce  sync.Once
	closed     chan struct{}
}

// NewRecentRecovery 使用父上下文建立回填管理器，限制不同场次的并发恢复数量。
func NewRecentRecovery(ctx context.Context, store *RecentStore, repository *Repository, brokers []string) *RecentRecovery {
	return &RecentRecovery{ctx: ctx, store: store, repository: repository, brokers: brokers, slots: make(chan struct{}, 4), running: make(map[string]bool), closed: make(chan struct{})}
}

// Trigger 合并本进程内重复请求，后台任务受 API 生命周期约束。
func (recovery *RecentRecovery) Trigger(room, session string) {
	key := recentKey(room, session)
	recovery.mu.Lock()
	if recovery.stopped || recovery.running[key] {
		recovery.mu.Unlock()
		return
	}
	select {
	case recovery.slots <- struct{}{}:
	default:
		recovery.mu.Unlock()
		return
	}
	recovery.running[key] = true
	recovery.wg.Add(1)
	recovery.mu.Unlock()
	// 每场回填使用独立期限，结束后释放本机合并标记和并发名额。
	go func() {
		defer recovery.wg.Done()
		// 所有返回路径都在同一把锁内移除任务标记并归还恢复名额。
		defer func() { recovery.mu.Lock(); delete(recovery.running, key); <-recovery.slots; recovery.mu.Unlock() }()
		ctx, cancel := context.WithTimeout(recovery.ctx, 45*time.Second)
		defer cancel()
		if err := recovery.Recover(ctx, room, session); err != nil && !errors.Is(err, ErrCacheWarming) && recovery.ctx.Err() == nil {
			slog.Warn("danmaku_recent_recovery_failed", "error", err)
		}
	}()
}

// Close 供独立调用收尾；进程关闭使用共享预算的 CloseContext。
func (recovery *RecentRecovery) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	_ = recovery.CloseContext(ctx)
}

// CloseContext 先禁止新 Add，再观察已有任务真实结束；超时不释放它们仍使用的客户端。
func (recovery *RecentRecovery) CloseContext(ctx context.Context) error {
	recovery.closeOnce.Do(func() {
		recovery.mu.Lock()
		recovery.stopped = true
		recovery.mu.Unlock()
		go func() { recovery.wg.Wait(); close(recovery.closed) }()
	})
	select {
	case <-recovery.closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("recent recovery tasks=%d: %w", len(recovery.slots), ctx.Err())
	}
}

//go:embed lua/recent_finish.lua
var finishRecentRecoveryLua string

var finishRecentRecovery = redis.NewScript(finishRecentRecoveryLua)

//go:embed lua/recent_release.lua
var releaseRecentRecoveryLua string

var releaseRecentRecovery = redis.NewScript(releaseRecentRecoveryLua)

//go:embed lua/recent_missing.lua
var markRecentMissingLua string

var markRecentMissing = redis.NewScript(markRecentMissingLua)

// Recover 在记录 Kafka 末端后等待 MySQL 事务检查点，恢复期间阻止该场次缓存消费者写入。
func (recovery *RecentRecovery) Recover(ctx context.Context, room, session string) error {
	key := recentKey(room, session)
	token := uuid.NewString()
	lock := key + ":lock"
	temp := key + ":build:" + token
	acquired, err := recovery.store.client.SetNX(ctx, lock, token, 60*time.Second).Result()
	if err != nil {
		return err
	}
	if !acquired {
		return ErrCacheWarming
	}
	// 返回时仅清理仍属于本令牌的恢复锁和临时集合。
	defer func() {
		// 取消后由原 TTL 回收，清理不能重新申请独立预算拖长回填或进程退出。
		if ctx.Err() != nil {
			return
		}
		cleanup, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_ = releaseRecentRecovery.Run(cleanup, recovery.store.client, []string{lock, temp}, token).Err()
	}()
	roomID, err := strconv.ParseUint(room, 10, 64)
	if err != nil {
		return err
	}
	sessionID, err := strconv.ParseUint(session, 10, 64)
	if err != nil {
		return err
	}
	valid, err := recovery.repository.SessionBelongs(ctx, roomID, sessionID)
	if err != nil {
		return err
	}
	if !valid {
		// 只有数据库明确确认不存在且仍持有锁时才短暂标记，故障不能写成不存在。
		marked, err := markRecentMissing.Run(ctx, recovery.store.client, []string{lock, key + ":ready"}, token).Int()
		if err != nil {
			return err
		}
		if marked != 1 {
			return fmt.Errorf("%w: 恢复锁已过期", ErrCacheWarming)
		}
		return nil
	}
	// 只查询 Topic 元数据，不订阅消费组，避免恢复任务抢占缓存分区。
	consumer, err := newKafkaClient(ctx, recovery.brokers, RecentCacheGroup)
	if err != nil {
		return err
	}
	// 元数据客户端不处理业务；其关闭同样只消耗回填剩余时间。
	defer func() { _ = consumer.CloseContext(ctx) }()
	targets, err := consumer.logOffsets(ctx, -1)
	if err != nil {
		return err
	}
	// Kafka 已接受的弹幕可能还没落库。等 MySQL 覆盖这次记下的分区位置，再读最近五分钟的明细。
	for {
		ready, err := recovery.repository.RecentCheckpointReady(ctx, room, consumer.TopicID(), targets)
		if err != nil {
			return err
		}
		if ready {
			break
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	now, err := recovery.store.client.Time(ctx).Result()
	if err != nil {
		return err
	}
	var lastID uint64
	for {
		rows, err := recovery.repository.RecentBatch(ctx, roomID, sessionID, lastID, now.Add(-5*time.Minute))
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		values := make([]redis.Z, 0, len(rows))
		for _, row := range rows {
			raw, err := json.Marshal(row.Event())
			if err != nil {
				return err
			}
			score := row.ServerReceivedAt.UnixMilli()
			values = append(values, redis.Z{Score: float64(score), Member: string(raw)})
			lastID = row.ID
		}
		// 每批同时追加临时缓存、裁剪容量并续期临时键。
		_, err = recovery.store.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.ZAddNX(ctx, temp, values...)
			pipe.ZRemRangeByRank(ctx, temp, 0, -int64(recentMaxItems)-1)
			pipe.Expire(ctx, temp, time.Minute)
			return nil
		})
		if err != nil {
			return err
		}
	}
	// 发布临时集合时再核对令牌。旧任务若在锁过期后才完成，会在这里放弃发布。
	result, err := finishRecentRecovery.Run(ctx, recovery.store.client, []string{lock, key, temp, key + ":ready"}, token, recentTTLMillis()).Int()
	if err != nil {
		return err
	}
	if result != 1 {
		return fmt.Errorf("%w: 恢复锁已过期", ErrCacheWarming)
	}
	return nil
}

// RecentBatch 限制每次读取的记录数，按主键推进恢复游标。
func (repository *Repository) RecentBatch(ctx context.Context, room, session, after uint64, cutoff time.Time) ([]Message, error) {
	var rows []Message
	err := repository.db.WithContext(ctx).Where("room_id = ? AND session_id = ? AND id > ? AND server_received_at > ?", room, session, after, cutoff).Order("id ASC").Limit(500).Find(&rows).Error
	return rows, err
}

// RecentCheckpointReady 禁止将隔离未解决事件视为已成功恢复。
func (repository *Repository) RecentCheckpointReady(ctx context.Context, room, topic string, targets map[int32]int64) (bool, error) {
	var topics []string
	if err := repository.db.WithContext(ctx).Table("worker_checkpoints").Distinct("topic_id").Where("consumer_group = ?", PersistenceGroup).Pluck("topic_id", &topics).Error; err != nil {
		return false, err
	}
	for _, savedTopic := range topics {
		if savedTopic != topic {
			return false, ErrBlocked
		}
	}
	for partition, target := range targets {
		if target <= 0 {
			continue
		}
		// rows 接收指定分区的持久化下一条位置，用于判断回填边界是否已覆盖。
		var rows []struct{ NextOffset int64 }
		err := repository.db.WithContext(ctx).Table("worker_checkpoints").Select("next_offset").Where("consumer_group = ? AND topic_id = ? AND partition_id = ?", PersistenceGroup, topic, partition).Limit(1).Find(&rows).Error
		if err != nil {
			return false, err
		}
		if len(rows) == 0 || rows[0].NextOffset < target {
			return false, nil
		}
		blocked, err := repository.hasOpenFailedRecentEvent(ctx, room, topic, partition, target)
		if err != nil {
			return false, err
		}
		if blocked {
			return false, errors.New("当前房间存在尚未修复的弹幕隔离事件")
		}
	}
	return true, nil
}

// hasOpenFailedRecentEvent 分页检查恢复边界之前的未解决隔离记录，判断是否影响指定房间。
func (repository *Repository) hasOpenFailedRecentEvent(ctx context.Context, room, topic string, partition int32, target int64) (bool, error) {
	lastOffset := int64(-1)
	for {
		// failures 分批接收未解决隔离记录的原文和截断状态，以核对房间影响。
		var failures []struct {
			RecordOffset int64
			RawPayload   []byte
			Truncated    bool
		}
		err := repository.db.WithContext(ctx).Table("failed_events").
			Select("record_offset, raw_payload, truncated").
			Where("consumer_group = ? AND topic_id = ? AND partition_id = ? AND record_offset > ? AND record_offset < ? AND status = ?",
				PersistenceGroup, topic, partition, lastOffset, target, "OPEN").
			Order("record_offset ASC").
			Limit(100).
			Find(&failures).Error
		if err != nil {
			return false, err
		}
		if len(failures) == 0 {
			return false, nil
		}
		for _, failure := range failures {
			if failedPayloadRoom(failure.RawPayload, failure.Truncated) == room {
				return true, nil
			}
		}
		lastOffset = failures[len(failures)-1].RecordOffset
		if len(failures) < 100 {
			return false, nil
		}
	}
}

// failedPayloadRoom 从未截断且可解码的异常正文提取房间编号，供回填完整性核对。
func failedPayloadRoom(raw []byte, truncated bool) string {
	if truncated {
		return ""
	}
	// payload 只读取异常原文中的房间编号，供判断未解决记录是否影响本房。
	var payload struct {
		RoomID string `json:"room_id"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return ""
	}
	return payload.RoomID
}
