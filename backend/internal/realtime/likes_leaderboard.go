package realtime

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
)

// BoardRow 定义公开榜单中一名用户的名次、编号、用户名和精确累计数。
type BoardRow struct {
	Rank     int    `json:"rank"`
	UserID   string `json:"user_id"`
	Username string `json:"username"`
	Count    string `json:"count"`
}

// BoardMe 定义当前用户的本场累计，以及进入前百时的公开名次。
type BoardMe struct {
	Count string `json:"count"`
	Rank  int    `json:"rank,omitempty"`
}

// BoardResponse 返回指定场次的投影版本、前百榜单与当前用户个人状态。
type BoardResponse struct {
	RoomID        string     `json:"room_id"`
	SessionID     string     `json:"session_id"`
	Epoch         string     `json:"projection_epoch"`
	Revision      string     `json:"revision"`
	LikesRevision string     `json:"likes_revision"`
	Top           []BoardRow `json:"top"`
	Me            BoardMe    `json:"me"`
}

// 单独串行化同场榜单的 Redis 读取与昵称补全。持此锁期间不再获取目录锁或房间锁。
// 每次替换整个前 100 名切片，调用方拿到的快照可在锁外读取。
type publicBoard struct {
	mu       sync.Mutex
	refresh  roomMutex
	epoch    string
	revision string
	rows     []BoardRow
}

var errBoardBusy = errors.New("本场榜单缓存正在读取")

// personalUpdate 保存单个用户的最新累计、版本及需要接收个人推送的本机连接。
type personalUpdate struct {
	revision int64
	count    string
	clients  map[*connection]struct{}
}

// readBoard 串行读取场次榜单并补全用户名，按调用用途取得共享缓存或临时快照。
func (manager *Manager) readBoard(ctx context.Context, view *audience, roomID, sessionID, userID string) (BoardResponse, error) {
	cache := &publicBoard{}
	if view != nil {
		cache = &view.board
	}
	cache.mu.Lock()
	if cache.refresh == nil {
		cache.refresh = make(roomMutex, 1)
	}
	refresh := cache.refresh
	cache.mu.Unlock()
	if userID == "" {
		// 广播读取可以留到下个周期，不在其他请求持有的缓存锁后排队。
		if !refresh.TryLock() {
			return BoardResponse{}, errBoardBusy
		}
	} else {
		if err := refresh.LockContext(ctx); err != nil {
			return BoardResponse{}, err
		}
	}
	defer refresh.Unlock()
	current := manager.current.Load()
	cache.mu.Lock()
	known, rows := cache.revision, append([]BoardRow{}, cache.rows...)
	if cache.epoch != current.epoch {
		known, rows = "", []BoardRow{}
	}
	cache.mu.Unlock()
	// 数据锁外执行网络请求；每场刷新令牌只限制同场查询，不阻塞其他房间。
	snap, err := current.projection.ReadBoard(ctx, roomID, sessionID, userID, known)
	if err != nil {
		return BoardResponse{}, err
	}
	if snap.Revision != known {
		rows, err = manager.resolveRows(ctx, snap.Top, rows)
		if err != nil {
			return BoardResponse{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return BoardResponse{}, err
	}
	cache.mu.Lock()
	if manager.current.Load() != current {
		cache.mu.Unlock()
		return BoardResponse{}, errBoardBusy
	}
	cache.epoch, cache.revision, cache.rows = current.epoch, snap.Revision, rows
	cache.mu.Unlock()
	answer := BoardResponse{
		RoomID: roomID, SessionID: sessionID, Epoch: current.epoch,
		Revision: snap.Revision, LikesRevision: snap.LikesRevision,
		Top: rows, Me: BoardMe{Count: snap.Personal},
	}
	for _, row := range rows {
		if row.UserID == userID {
			answer.Me.Rank = row.Rank
			break
		}
	}
	return answer, nil
}

// resolveRows 复用已有用户名，批量查询缺失账号后组装带名次的公开榜单。
func (manager *Manager) resolveRows(ctx context.Context, ranked []likes.RankedUser, previous []BoardRow) ([]BoardRow, error) {
	names := make(map[string]string, len(previous))
	for _, row := range previous {
		names[row.UserID] = row.Username
	}
	var missing []uint64
	for _, item := range ranked {
		if _, ok := names[item.UserID]; ok {
			continue
		}
		id, err := strconv.ParseUint(item.UserID, 10, 64)
		if err != nil {
			return nil, err
		}
		missing = append(missing, id)
	}
	if len(missing) > 0 {
		found, err := manager.users.Names(ctx, missing)
		if err != nil {
			return nil, err
		}
		for id, name := range found {
			names[id] = name
		}
	}
	rows := make([]BoardRow, 0, len(ranked))
	for i, item := range ranked {
		rows = append(rows, BoardRow{Rank: i + 1, UserID: item.UserID, Username: names[item.UserID], Count: item.Count})
	}
	return rows, nil
}

// Leaderboard 供通过登录和场次校验的 HTTP 请求读取，个人数据只属于当前请求。
func (manager *Manager) Leaderboard(ctx context.Context, roomID, sessionID, userID uint64) (BoardResponse, error) {
	if err := manager.beginRoomRead(ctx); err != nil {
		return BoardResponse{}, err
	}
	defer manager.endRoomRead()
	if !manager.available.Load() {
		return BoardResponse{}, errors.New("实时点赞暂不可用")
	}
	if err := manager.current.Load().initializer.EnsureSession(ctx, roomID, sessionID); err != nil {
		manager.projectionReadFailed(ctx, err)
		return BoardResponse{}, err
	}
	view := manager.lookup(sessionID)
	answer, err := manager.readBoard(ctx, view, strconv.FormatUint(roomID, 10), strconv.FormatUint(sessionID, 10), strconv.FormatUint(userID, 10))
	if err != nil || view == nil {
		if err != nil {
			manager.projectionReadFailed(ctx, err)
		}
		return answer, err
	}
	version, err := strconv.ParseInt(answer.Revision, 10, 64)
	if err != nil {
		return BoardResponse{}, err
	}
	// 首个 HTTP 快照可作为差量起点。readBoard 已释放缓存锁，房间锁只保护分发进度。
	if err := view.mu.LockContext(ctx); err != nil {
		return BoardResponse{}, err
	}
	if !view.closed.Load() && view.lastTop == nil && view.wantedBoard == 0 {
		view.sentBoard, view.lastTop = version, answer.Top
	}
	view.mu.Unlock()
	return answer, nil
}

// projectionReadFailed 只把依赖或投影错误升级为恢复保护，用户取消和本地竞争不影响全局能力。
func (manager *Manager) projectionReadFailed(ctx context.Context, err error) {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errBoardBusy) {
		return
	}
	manager.SetAvailable(false)
}

// delta 仅发变化的名次；超过单帧预算时客户端按版本获取一次 HTTP 快照。
func boardDelta(old []BoardRow, base string, board BoardResponse) ([]byte, error) {
	changes := make([]BoardRow, 0)
	for i, row := range board.Top {
		if i >= len(old) || row != old[i] {
			changes = append(changes, row)
		}
	}
	data := map[string]any{
		"room_id": board.RoomID, "session_id": board.SessionID, "projection_epoch": board.Epoch,
		"revision": board.Revision, "base_revision": base, "size": len(board.Top), "changes": changes,
	}
	frame, err := encodeFrame("LIKE_BOARD_DELTA", data)
	if err != nil || len(frame) <= 8*1024 {
		return frame, err
	}
	return encodeFrame("LIKE_BOARD_REFRESH", map[string]string{"room_id": board.RoomID, "session_id": board.SessionID, "projection_epoch": board.Epoch, "revision": board.Revision})
}

// RunLeaderboard 每秒合并处理公开榜单与个人累计，收到取消信号后退出。
func (manager *Manager) RunLeaderboard(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			manager.flushLeaderboard(ctx)
		}
	}
}

// personalSnapshot 保存一次个人推送对应的版本、累计数和固定收件人快照。
type personalSnapshot struct {
	revision int64
	count    string
	clients  []*connection
}

// flushLeaderboard 遍历本机活动场次，在点赞可用且未取消时刷新榜单推送。
func (manager *Manager) flushLeaderboard(ctx context.Context) {
	for sessionID, view := range manager.roomList() {
		if ctx.Err() != nil || !manager.available.Load() {
			return
		}
		manager.flushRoomLeaderboard(ctx, sessionID, view)
	}
}

// flushRoomLeaderboard 取走本场待发个人更新，读取公开榜变化并按基础版本生成差量。
func (manager *Manager) flushRoomLeaderboard(ctx context.Context, sessionID uint64, view *audience) {
	// 忙场次的待发标记仍留在房间，下一轮再取，定时器可继续处理其他场次。
	if !view.mu.TryLock() {
		manager.metrics.skips.WithLabelValues("board_room_busy").Inc()
		return
	}
	if view.closed.Load() || !manager.available.Load() {
		view.mu.Unlock()
		return
	}
	// 个人数、版本和收件人必须属于同一时刻。取走后，新点赞会重新标记该用户。
	personal := make([]personalSnapshot, 0, len(view.dirtyPeople))
	for id, update := range view.dirtyPeople {
		personal = append(personal, personalSnapshot{update.revision, update.count, copyClients(update.clients)})
		delete(view.dirtyPeople, id)
	}
	base, previous := view.sentBoard, view.lastTop
	needsBoard := view.wantedBoard > base
	view.mu.Unlock()

	sessionText := strconv.FormatUint(sessionID, 10)
	for _, update := range personal {
		frame, err := encodeFrame("MY_LIKES_UPDATE", map[string]string{
			"session_id": sessionText, "projection_epoch": manager.current.Load().epoch,
			"likes_revision": strconv.FormatInt(update.revision, 10), "count": update.count,
		})
		if err != nil {
			slog.Error("encode_personal_likes", "error", err)
			continue
		}
		manager.sendRoomFrame(view, update.clients, &outbound{payload: frame}, true)
	}
	if !needsBoard {
		return
	}
	read, cancel := context.WithTimeout(ctx, time.Second)
	board, err := manager.readBoard(read, view, strconv.FormatUint(view.roomID, 10), sessionText, "")
	cancel()
	if err != nil {
		// 只在分发成功生成差量后推进版本，读失败可在下一轮重试。
		reason := "board_read_error"
		if errors.Is(err, errBoardBusy) {
			reason = "board_cache_busy"
		}
		manager.metrics.skips.WithLabelValues(reason).Inc()
		return
	}
	version, err := strconv.ParseInt(board.Revision, 10, 64)
	if err != nil || version <= base {
		return
	}
	frame, err := boardDelta(previous, strconv.FormatInt(base, 10), board)
	if err != nil {
		slog.Error("encode_board_delta", "error", err)
		return
	}
	if !view.mu.TryLock() {
		manager.metrics.skips.WithLabelValues("board_room_busy").Inc()
		return
	}
	if view.closed.Load() || !manager.available.Load() || view.sentBoard != base {
		view.mu.Unlock()
		return
	}
	clients := copyClients(view.clients)
	view.lastTop, view.sentBoard = board.Top, version
	if version >= view.wantedBoard {
		view.boardSince.Store(nil)
	}
	view.mu.Unlock()
	manager.sendRoomFrame(view, clients, &outbound{payload: frame}, true)
}
