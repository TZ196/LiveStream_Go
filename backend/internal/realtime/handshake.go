package realtime

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// ServeHTTP 消费一次性票据，完成 WebSocket 握手并读取用户消息。
func (manager *Manager) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	join, cancelJoin := context.WithTimeout(request.Context(), manager.joinTimeout)
	defer cancelJoin()
	request = request.WithContext(join)
	roomText := strings.TrimPrefix(request.URL.Path, "/ws/rooms/")
	roomID, err := strconv.ParseUint(roomText, 10, 64)
	query := request.URL.Query()
	if err != nil || roomID == 0 || strconv.FormatUint(roomID, 10) != roomText || len(query) != 1 || len(query["ticket"]) != 1 {
		http.Error(writer, "invalid request", http.StatusBadRequest)
		return
	}
	origin := request.Header.Get("Origin")
	proof, err := manager.Tickets.consume(query.Get("ticket"), roomID, origin)
	if err != nil {
		http.Error(writer, "invalid ticket", http.StatusUnauthorized)
		return
	}
	userID := strconv.FormatUint(proof.identity.UserID, 10)
	if status := manager.reserveConnection(join, userID); status != 0 {
		writer.Header().Set("Retry-After", "1")
		http.Error(writer, "connection capacity exceeded", status)
		return
	}
	// 总名额覆盖握手和读写收尾；每账号的握手标记在 upgradeConnection 返回时就释放。
	defer manager.freeConnection()
	member, previous := manager.upgradeConnection(writer, request, proof, userID)
	if member != nil {
		manager.runConnection(join, cancelJoin, member, previous, proof)
	}
}

// upgradeConnection 检查票据中的场次，完成 HTTP 升级并登记成员。
func (manager *Manager) upgradeConnection(writer http.ResponseWriter, request *http.Request, proof ticket, userID string) (*roomMember, ownershipRecord) {
	defer manager.endHandshake(userID)
	join := request.Context()
	check, cancel := context.WithTimeout(join, time.Second)
	session, err := manager.rooms.ActiveSession(check, proof.roomID)
	cancel()
	if errors.Is(err, room.ErrUnavailable) {
		http.Error(writer, "room check unavailable", http.StatusServiceUnavailable)
		return nil, ownershipRecord{}
	}
	if err != nil || session.ID != proof.sessionID {
		http.Error(writer, "room closed", http.StatusConflict)
		return nil, ownershipRecord{}
	}
	connectionID, err := uuid.NewRandom()
	if err != nil {
		http.Error(writer, "connection unavailable", http.StatusServiceUnavailable)
		return nil, ownershipRecord{}
	}
	// 升级握手时再次检查 Origin 与票据绑定来源一致。
	remaining := time.Until(deadlineOf(join))
	if remaining <= 0 {
		http.Error(writer, "connection admission timeout", http.StatusServiceUnavailable)
		return nil, ownershipRecord{}
	}
	upgrader := websocket.Upgrader{
		HandshakeTimeout: min(3*time.Second, remaining),
		CheckOrigin: func(r *http.Request) bool {
			return r.Header.Get("Origin") == proof.origin
		},
	}
	socket, err := upgrader.Upgrade(writer, request, nil)
	if err != nil {
		return nil, ownershipRecord{}
	}
	owner := ownershipRecord{
		UserID:       userID,
		InstanceID:   manager.instanceID,
		ConnectionID: connectionID.String(),
		RoomID:       strconv.FormatUint(proof.roomID, 10),
		SessionID:    strconv.FormatUint(session.ID, 10),
		WatchID:      proof.watch.watchID,
		RunID:        proof.watch.runID,
		Active:       true,
	}
	client := manager.newConnection(socket)
	return manager.claimMember(join, proof, owner, client)
}

// claimMember 在升级后再次核对场次，取得 Redis 归属，再在停机准入锁内登记。
func (manager *Manager) claimMember(join context.Context, proof ticket, owner ownershipRecord, client *connection) (*roomMember, ownershipRecord) {
	// WebSocket 升级期间主播可能已经关播。重新核对场次后才允许新窗口接管旧观看。
	if err := manager.beginRoomRead(join); err != nil {
		endSocket(join, client.socket, "ownership_unavailable")
		return nil, ownershipRecord{}
	}
	check, cancel := context.WithTimeout(join, time.Second)
	active, err := manager.rooms.ActiveSession(check, proof.roomID)
	cancel()
	if manager.stopping.Load() || err != nil || active.ID != proof.sessionID {
		manager.endRoomRead()
		reason := "room_closed"
		if errors.Is(err, room.ErrUnavailable) {
			reason = "ownership_unavailable"
		}
		endSocket(join, client.socket, reason)
		return nil, ownershipRecord{}
	}
	confirmed, previous, deadline, err := manager.ownership.claim(join, owner, proof)
	if err != nil || !deadline.After(time.Now()) {
		manager.endRoomRead()
		if confirmed.Active {
			manager.ownership.release(join, confirmed)
		}
		reason := "ownership_unavailable"
		switch {
		case errors.Is(err, ErrWatchReplaced):
			reason = "replaced"
		case errors.Is(err, ErrWatchExpired):
			reason = "watch_expired"
		case !proof.identity.ExpiresAt.After(time.Now()):
			reason = "auth_expired"
		}
		endSocket(join, client.socket, reason)
		return nil, ownershipRecord{}
	}
	client.leaseUntil = deadline
	client.authUntil = proof.identity.ExpiresAt
	// 停机与最终登记共用短临界区，异步关闭不能漏掉刚登记的连接。
	manager.admission.Lock()
	if manager.stopping.Load() || join.Err() != nil {
		manager.admission.Unlock()
		manager.endRoomRead()
		manager.ownership.release(join, confirmed)
		_ = client.socket.Close()
		return nil, ownershipRecord{}
	}
	member := manager.activate(proof.roomID, proof.sessionID, confirmed, client)
	manager.admission.Unlock()
	manager.endRoomRead()
	return member, previous
}

// deadlineOf 读取本模块已保证有截止时间的接入 Context。
func deadlineOf(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}
