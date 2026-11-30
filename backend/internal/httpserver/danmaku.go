package httpserver

import (
	"context"
	"errors"
	"strconv"

	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"github.com/cloudwego/hertz/pkg/app"
)

// EnableDanmakuHistory 在监听前注册；审核词库损坏不影响已落库历史查询。
func (s *Server) EnableDanmakuHistory(repository *danmaku.Repository) {
	s.danmaku = repository
	s.Hertz.GET("/api/v1/rooms/:id/danmaku", s.businessRequest, s.authenticate, s.danmakuHistory)
}

// EnableDanmakuRecent 提供只读取 Redis 的最近弹幕。
func (s *Server) EnableDanmakuRecent(store *danmaku.RecentStore, recovery *danmaku.RecentRecovery) {
	limiter := &recentQueryLimiter{counts: make(map[uint64]int)}
	// 最近查询在身份校验后执行用户限频，再读取缓存或触发受限回填。
	s.Hertz.GET("/api/v1/rooms/:id/danmaku/recent", s.businessRequest, s.authenticate, func(ctx context.Context, c *app.RequestContext) {
		value, _ := c.Get("identity")
		identity, ok := value.(user.Identity)
		if !ok {
			writeAPIError(c, 401, "UNAUTHORIZED", "请先登录", false)
			return
		}
		if allowed, retryAfter := limiter.allow(identity.UserID); !allowed {
			c.Header("Retry-After", strconv.Itoa(retryAfter))
			writeAPIError(c, 429, "RATE_LIMITED", "最近弹幕查询过于频繁，请稍后重试", true)
			return
		}
		roomID, ok := readRoomID(c)
		if !ok {
			return
		}
		args := c.QueryArgs()
		invalid := false
		// 遍历近期查询参数，拒绝协议未定义的字段或重复参数。
		args.VisitAll(func(key, value []byte) {
			if (string(key) != "cursor" && string(key) != "session_id") || len(value) == 0 || len(args.PeekAll(string(key))) != 1 {
				invalid = true
			}
		})
		cursor := string(args.Peek("cursor"))
		session := string(args.Peek("session_id"))
		sessionID, sessionErr := strconv.ParseUint(session, 10, 64)
		if invalid || len(cursor) > 6000 || sessionErr != nil || sessionID == 0 || strconv.FormatUint(sessionID, 10) != session {
			writeAPIError(c, 400, "INVALID_ARGUMENT", "分页参数无效", false)
			return
		}
		room := strconv.FormatUint(roomID, 10)
		page, err := store.Page(ctx, room, session, cursor)
		if errors.Is(err, danmaku.ErrInvalidRecentCursor) {
			writeAPIError(c, 400, "INVALID_CURSOR", "分页游标无效", false)
			return
		}
		if errors.Is(err, danmaku.ErrRecentSessionMissing) {
			writeAPIError(c, 404, "ROOM_NOT_FOUND", "房间中不存在该场次", false)
			return
		}
		if errors.Is(err, danmaku.ErrCacheWarming) {
			recovery.Trigger(room, session)
			writeAPIError(c, 503, "CACHE_WARMING", "最近弹幕正在恢复，请稍后重试", true)
			return
		}
		if err != nil {
			writeAPIError(c, 503, "DEPENDENCY_UNAVAILABLE", "最近弹幕暂不可用", true)
			return
		}
		c.Header("Cache-Control", "no-store")
		writeData(c, 200, page)
	})
}

// danmakuHistory 校验房间、场次与分页参数，再查询 MySQL 中已经持久化的弹幕。
func (s *Server) danmakuHistory(ctx context.Context, c *app.RequestContext) {
	roomID, ok := readRoomID(c)
	if !ok {
		return
	}
	if _, err := s.rooms.Get(ctx, roomID); err != nil {
		s.roomError(ctx, c, err)
		return
	}
	query := c.QueryArgs()
	invalid := false
	// 遍历历史查询参数，拒绝协议未定义的字段或重复参数。
	query.VisitAll(func(key, value []byte) {
		name := string(key)
		if name != "session_id" && name != "limit" && name != "cursor" {
			invalid = true
		}
		if len(query.PeekAll(name)) != 1 || len(value) == 0 {
			invalid = true
		}
	})
	if invalid {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "历史查询参数无效", false)
		return
	}
	limit := 20
	var err error
	if raw := string(query.Peek("limit")); raw != "" {
		limit, err = strconv.Atoi(raw)
	}
	if err != nil || limit < 1 || limit > 100 {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "每页数量须为 1 至 100", false)
		return
	}
	var sessionID uint64
	if raw := string(query.Peek("session_id")); raw != "" {
		sessionID, err = strconv.ParseUint(raw, 10, 64)
		if err != nil || sessionID == 0 || strconv.FormatUint(sessionID, 10) != raw {
			writeAPIError(c, 400, "INVALID_ARGUMENT", "场次编号无效", false)
			return
		}
		valid, checkErr := s.danmaku.SessionBelongs(ctx, roomID, sessionID)
		if checkErr != nil {
			writeAPIError(c, 503, "DEPENDENCY_UNAVAILABLE", "暂时无法查询场次", true)
			return
		}
		if !valid {
			writeAPIError(c, 404, "ROOM_NOT_FOUND", "房间中不存在该场次", false)
			return
		}
	}
	result, err := s.danmaku.History(ctx, roomID, sessionID, limit, string(query.Peek("cursor")))
	if err != nil {
		fault := danmaku.AsFault(err)
		status := 400
		if fault.Retryable {
			status = 503
		}
		writeAPIError(c, status, fault.Code, fault.Message, fault.Retryable)
		return
	}
	writeData(c, 200, result)
}
