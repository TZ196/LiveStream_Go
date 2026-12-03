package likes

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

// ErrRequestConflict 只表示已有可信的同编号登记，且业务内容不同。
var ErrRequestConflict = errors.New("同一点赞编号已登记了不同的次数或场次")
var errRequestUncertain = errors.New("缺少原点赞请求依据，等待原请求核对")

//go:embed lua/bind_request.lua
var bindRequestLua string
var bindRequest = redis.NewScript(leaderboardLua + bindRequestLua)

func (projection *ProjectionRepository) requestPrefix() string {
	return "ls:v1:like-requests:" + projection.topicID + ":"
}

func likeFingerprint(event LikeEvent) string { return event.UserID + ":" + event.RequestHash }

// prepareRequestLedger 在开放点赞前绑定到本次 Redis 实例。只在账本丢失或换代时设置保护时间。
func (recovery *Recovery) prepareRequestLedger(ctx context.Context, admin *Consumer, projection *ProjectionRepository) error {
	key := projection.requestPrefix() + "identity"
	expected := projection.topicID + ":" + projection.runID + ":"
	old, err := recovery.client.Get(ctx, key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if strings.HasPrefix(old, expected) {
		cutoff, err := strconv.ParseInt(strings.TrimPrefix(old, expected), 10, 64)
		if err != nil || cutoff < 0 {
			return fmt.Errorf("%w: 点赞请求账本的保护时间无效", ErrRecoveryBlocked)
		}
		return nil
	}
	var used bool
	if err := recovery.db.WithContext(ctx).Raw("SELECT EXISTS(SELECT 1 FROM projection_state WHERE id=1)").Scan(&used).Error; err != nil {
		return err
	}
	if !used {
		ends, err := admin.logOffsets(ctx, -1)
		if err != nil {
			return err
		}
		for _, end := range ends {
			if end > 0 {
				used = true
				break
			}
		}
	}
	var cutoff int64
	if used || old != "" {
		now, err := recovery.client.Time(ctx).Result()
		if err != nil {
			return err
		}
		cutoff = now.Add(5 * time.Minute).UnixMilli()
		slog.Warn("like_request_history_guard", "topic_id", projection.topicID, "request_cutoff_ms", cutoff)
	}
	// 只有一个持有点赞准入的 API。核验与重建期间禁止发布，登记脚本还会原子检查运行编号。
	return recovery.client.Set(ctx, key, fmt.Sprintf("%s%d", expected, cutoff), 0).Err()
}

// BindRequest 用独立于投影代次的登记固定请求。首次发布和结果未知时的补发共用此入口。
func (initializer *ProjectionInitializer) BindRequest(ctx context.Context, event LikeEvent) error {
	projection := initializer.projection
	prefix := projection.requestPrefix()
	keys := []string{prefix + "identity", prefix + event.EventID, "ls:v1:projection:" + projection.epoch + ":processed:" + event.EventID}
	expected := projection.topicID + ":" + projection.runID + ":"
	expires := time.UnixMilli(event.Timestamp).Add(25 * time.Hour).UnixMilli()
	saved := "unread"
	for {
		result, err := bindRequest.Run(ctx, projection.client, keys, expected, likeFingerprint(event), event.Timestamp, expires, saved, projection.runID).Text()
		if err != nil {
			return err
		}
		switch result {
		case "ok":
			return nil
		case "conflict":
			return ErrRequestConflict
		case "unknown":
			return errRequestUncertain
		case "lookup":
			// 未见的请求先核对历史，再回到同一脚本与并发登记竞争。SQL 只读。
			row, found, err := findSavedLike(initializer.db.WithContext(ctx), event)
			if err != nil {
				return err
			}
			saved = ""
			if found {
				saved = row.UserID + ":" + row.RequestHash
			}
		default:
			return errors.New("点赞登记返回了未知状态")
		}
	}
}

func findSavedLike(tx *gorm.DB, event LikeEvent) (likeIdentity, bool, error) {
	var row recoveryEvent
	result := savedLikes(tx).Where("i.user_id=? AND i.request_id=?", event.UserID, event.RequestID).Limit(1).Scan(&row)
	if result.Error != nil || result.RowsAffected == 0 {
		return likeIdentity{}, false, result.Error
	}
	id, err := row.identity()
	if err != nil {
		return likeIdentity{}, false, err
	}
	if id.EventID != event.EventID {
		return likeIdentity{}, false, ErrRecoveryBlocked
	}
	return id, true, nil
}
