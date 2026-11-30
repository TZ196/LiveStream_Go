package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"github.com/cloudwego/hertz/pkg/app"
)

// roomResponse 定义房间对外返回的归属、状态、场次和时间信息。
type roomResponse struct {
	ID        string  `json:"id"`
	OwnerID   string  `json:"owner_id"`
	Title     string  `json:"title"`
	Status    string  `json:"status"`
	CreatedAt string  `json:"created_at"`
	ClosedAt  *string `json:"closed_at"`
}

// publicRoom 把房间数据库记录中的编号与时间转换成接口约定的格式。
func publicRoom(value room.Room) roomResponse {
	response := roomResponse{
		ID:        strconv.FormatUint(value.ID, 10),
		OwnerID:   strconv.FormatUint(value.OwnerID, 10),
		Title:     value.Title,
		Status:    value.Status,
		CreatedAt: value.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	if value.ClosedAt != nil {
		closedAt := value.ClosedAt.UTC().Format("2006-01-02T15:04:05.000Z")
		response.ClosedAt = &closedAt
	}
	return response
}

// roomIdentity 取得本次请求已经验证的用户身份，失败时返回认证错误。
func roomIdentity(c *app.RequestContext) (user.Identity, bool) {
	value, _ := c.Get("identity")
	identity, ok := value.(user.Identity)
	if !ok {
		writeAPIError(c, 401, "UNAUTHORIZED", "请先登录", false)
	}
	return identity, ok
}

// readRoomID 将路径中的房间编号解析为规范正整数，拒绝无效输入。
func readRoomID(c *app.RequestContext) (uint64, bool) {
	value := c.Param("id")
	id, err := strconv.ParseUint(value, 10, 64)
	if err != nil || id == 0 || strconv.FormatUint(id, 10) != value {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "房间编号须为正整数", false)
		return 0, false
	}
	return id, true
}

// readRoomObject 按指定字段解析房间操作的单个 JSON 对象，拒绝多余内容。
func readRoomObject(c *app.RequestContext, input any) bool {
	mediaType, params, err := mime.ParseMediaType(string(c.Request.Header.ContentType()))
	charset := params["charset"]
	if err != nil || mediaType != "application/json" || (charset != "" && !strings.EqualFold(charset, "utf-8")) {
		writeAPIError(c, 415, "UNSUPPORTED_MEDIA_TYPE", "请使用 UTF-8 的 application/json 请求", false)
		return false
	}
	body := bytes.TrimSpace(c.Request.Body())
	if c.QueryArgs().Len() != 0 || !utf8.Valid(body) || len(body) == 0 || body[0] != '{' {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "请求须为单个 JSON 对象，且不接受查询参数", false)
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(input); err != nil {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "请求字段或格式不正确", false)
		return false
	}
	var trailing any
	if err = decoder.Decode(&trailing); err != io.EOF {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "请求只能包含一个 JSON 对象", false)
		return false
	}
	return true
}

// createRoom 验证建房输入与身份，通过场次变更准入后创建房间和首场直播。
func (s *Server) createRoom(ctx context.Context, c *app.RequestContext) {
	identity, ok := roomIdentity(c)
	if !ok {
		return
	}
	// input 只接收新房间标题，房主身份从认证结果取得。
	var input struct {
		Title string `json:"title"`
	}
	if !readRoomObject(c, &input) {
		return
	}
	if s.realtime != nil {
		if !s.beginRoomChange(ctx, c) {
			return
		}
		defer s.realtime.UnlockAdmission()
	}
	value, err := s.rooms.Create(ctx, identity.UserID, input.Title)
	if err != nil {
		s.roomError(ctx, c, err)
		return
	}
	writeData(c, 201, publicRoom(value))
}

// getRoom 解析路径编号并返回指定房间的公开信息。
func (s *Server) getRoom(ctx context.Context, c *app.RequestContext) {
	id, ok := readRoomID(c)
	if !ok {
		return
	}
	if c.QueryArgs().Len() != 0 || len(c.Request.Body()) != 0 {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "房间详情不接受查询参数或请求体", false)
		return
	}
	value, err := s.rooms.Get(ctx, id)
	if err != nil {
		s.roomError(ctx, c, err)
		return
	}
	writeData(c, 200, publicRoom(value))
}

// listRooms 校验状态、房主筛选和游标，返回房间分页列表。
func (s *Server) listRooms(ctx context.Context, c *app.RequestContext) {
	identity, ok := roomIdentity(c)
	if !ok {
		return
	}
	invalid := len(c.Request.Body()) != 0
	seen := make(map[string]bool)
	// Hertz 遍历查询参数时调用此回调，拒绝未知字段和重复参数。
	c.QueryArgs().VisitAll(func(key, _ []byte) {
		name := string(key)
		if seen[name] || (name != "status" && name != "owner" && name != "limit" && name != "cursor") {
			invalid = true
		}
		seen[name] = true
	})
	if invalid {
		writeAPIError(c, 400, "INVALID_ARGUMENT", "查询参数无效、重复或包含请求体", false)
		return
	}
	options := room.ListOptions{Status: room.Open, Limit: 20, Cursor: c.Query("cursor")}
	if seen["status"] {
		options.Status = c.Query("status")
	}
	if seen["owner"] {
		if c.Query("owner") != "me" {
			writeAPIError(c, 400, "INVALID_ARGUMENT", "owner 只允许为 me", false)
			return
		}
		options.OwnerID = identity.UserID
	}
	if seen["limit"] {
		limit, err := strconv.Atoi(c.Query("limit"))
		if err != nil {
			writeAPIError(c, 400, "INVALID_ARGUMENT", "每页条数须为 1–100 的整数", false)
			return
		}
		options.Limit = limit
	}
	values, next, err := s.rooms.List(ctx, options)
	if err != nil {
		s.roomError(ctx, c, err)
		return
	}
	items := make([]roomResponse, 0, len(values))
	for _, value := range values {
		items = append(items, publicRoom(value))
	}
	// 分页响应将本页公开房间列表和下一页游标一起返回。
	response := struct {
		Items      []roomResponse `json:"items"`
		NextCursor *string        `json:"next_cursor"`
	}{Items: items, NextCursor: next}
	writeData(c, 200, response)
}

// closeRoom 验证房主权限并关闭当前直播，成功后移除房间内的实时连接。
func (s *Server) closeRoom(ctx context.Context, c *app.RequestContext) {
	identity, ok := roomIdentity(c)
	if !ok {
		return
	}
	id, ok := readRoomID(c)
	if !ok {
		return
	}
	var input struct{}
	if !readRoomObject(c, &input) {
		return
	}
	if s.realtime != nil {
		if !s.beginRoomChange(ctx, c) {
			return
		}
	}
	value, err := s.rooms.Close(ctx, id, identity.UserID)
	if s.realtime != nil {
		if err == nil {
			s.realtime.DetachRoom(id)
		}
		s.realtime.UnlockAdmission()
	}
	if err != nil {
		s.roomError(ctx, c, err)
		return
	}
	writeData(c, 200, publicRoom(value))
}

// reopenRoom 通过房间变更准入重新开播，初始化新场次所需的实时状态。
func (s *Server) reopenRoom(ctx context.Context, c *app.RequestContext) {
	identity, ok := roomIdentity(c)
	if !ok {
		return
	}
	id, ok := readRoomID(c)
	if !ok {
		return
	}
	var input struct{}
	if !readRoomObject(c, &input) {
		return
	}
	if s.realtime != nil {
		if !s.beginRoomChange(ctx, c) {
			return
		}
		defer s.realtime.UnlockAdmission()
	}
	value, err := s.rooms.Reopen(ctx, id, identity.UserID)
	if err != nil {
		s.roomError(ctx, c, err)
		return
	}
	writeData(c, 200, publicRoom(value))
}

// beginRoomChange 区分调用方等待取消和业务暂停，保持既有错误外壳。
func (s *Server) beginRoomChange(ctx context.Context, c *app.RequestContext) bool {
	err := s.realtime.BeginRoomChange(ctx)
	if err == nil {
		return true
	}
	if ctx.Err() != nil {
		s.roomError(ctx, c, fmt.Errorf("%w: %w", room.ErrUnavailable, err))
	} else {
		writeAPIError(c, 503, "LIKES_UNAVAILABLE", "点赞恢复期间暂不能改变直播场次", true)
	}
	return false
}

// roomError 将房间权限、状态、输入及依赖错误转换成统一 HTTP 响应。
func (s *Server) roomError(ctx context.Context, c *app.RequestContext, err error) {
	switch {
	case errors.Is(err, room.ErrInvalidTitle), errors.Is(err, room.ErrInvalidList):
		writeAPIError(c, 400, "INVALID_ARGUMENT", err.Error(), false)
	case errors.Is(err, room.ErrInvalidCursor):
		writeAPIError(c, 400, "INVALID_CURSOR", err.Error(), false)
	case errors.Is(err, room.ErrNotFound):
		writeAPIError(c, 404, "ROOM_NOT_FOUND", err.Error(), false)
	case errors.Is(err, room.ErrForbidden):
		writeAPIError(c, 403, "FORBIDDEN", err.Error(), false)
	case errors.Is(err, room.ErrUnavailable):
		c.Header("Retry-After", "1")
		s.logger.ErrorContext(ctx, "room_dependency_unavailable", "trace_id", traceID(c))
		writeAPIError(c, 503, "DEPENDENCY_UNAVAILABLE", "服务暂不可用，请稍后确认房间状态", true)
	default:
		s.logger.ErrorContext(ctx, "room_operation_failed", "trace_id", traceID(c))
		writeAPIError(c, 500, "INTERNAL_ERROR", "服务暂时无法处理请求", false)
	}
}
