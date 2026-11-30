package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// Manager 管理共享房间连接、场次分发和独立业务能力；生命周期归 API 所有。
type Manager struct {
	Tickets          *Tickets
	rooms            *room.Service
	producer         *likes.Producer
	users            *user.Repository
	current          atomic.Pointer[projectionState]
	state            atomic.Value // CHECKING、READY、RECOVERING、BLOCKED；只存 string。
	available        atomic.Bool
	admission        sync.Mutex // 只保护准入状态，不跨外部 I/O。
	roomChanges      roomMutex
	roomReaders      int
	roomChanging     bool
	admissionChanged chan struct{}
	likeAdmission    sync.Mutex
	publishing       int
	publishesChanged chan struct{}
	likesEnabled     atomic.Bool
	danmaku          atomic.Pointer[danmaku.Service]
	dispatchCtx      context.Context
	dispatchCancel   context.CancelFunc
	dispatchWait     sync.WaitGroup
	connectionWait   sync.WaitGroup
	closeOnce        sync.Once
	closeDone        chan struct{}
	cleanupCtx       context.Context // 受 admission 保护，关闭时切换到进程总预算。
	mu               sync.RWMutex
	audiences        map[uint64]*audience
	metrics          *deliveryMetrics
	connections      atomic.Uint64
	stopping         atomic.Bool // 停止状态也供锁外的已准入操作读取
	instanceID       string
	ownership        *ownershipStore // 启动前设置
	connectionLimit  int
	joinTimeout      time.Duration
	presenceMu       sync.Mutex
	members          map[string]*roomMember // 下列字段在 presenceMu 下修改。
	handshakes       map[string]struct{}
	heldConnections  int
	onlineRevision   uint64
}

// frame 定义浏览器上行帧的协议版本、类型、场次、请求编号与业务载荷。
type frame struct {
	Version   int             `json:"version"`
	Type      string          `json:"type"`
	SessionID string          `json:"session_id"`
	RequestID string          `json:"request_id"`
	Data      json.RawMessage `json:"data"`
}

// NewManager 组装房间查询、一次性票据和 Kafka Producer。
func NewManager(rooms *room.Service, producer *likes.Producer, projection *likes.ProjectionRepository, initializer *likes.ProjectionInitializer, users *user.Repository, epoch string) *Manager {
	manager := &Manager{Tickets: NewTickets(), rooms: rooms, producer: producer, users: users, audiences: make(map[uint64]*audience)}
	manager.instanceID = uuid.NewString()
	manager.members = make(map[string]*roomMember)
	manager.handshakes = make(map[string]struct{})
	manager.roomChanges = make(roomMutex, 1)
	manager.admissionChanged = make(chan struct{})
	manager.publishesChanged = make(chan struct{})
	manager.joinTimeout = 6 * time.Second
	manager.closeDone = make(chan struct{})
	manager.current.Store(&projectionState{projection: projection, initializer: initializer, epoch: epoch, generation: 1})
	manager.state.Store("BLOCKED")
	if producer != nil || projection != nil {
		manager.likesEnabled.Store(true)
		manager.state.Store("CHECKING")
	}
	manager.dispatchCtx, manager.dispatchCancel = context.WithCancel(context.Background())
	manager.metrics = newDeliveryMetrics(manager)
	return manager
}

// ServeHTTP 消费一次性票据，完成 WebSocket 握手并读取用户消息。
func (manager *Manager) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	join, cancelJoin := context.WithTimeout(request.Context(), manager.joinTimeout)
	defer cancelJoin()
	request = request.WithContext(join)
	roomText := strings.TrimPrefix(request.URL.Path, "/ws/rooms/")
	roomID, err := strconv.ParseUint(roomText, 10, 64)
	if err != nil || roomID == 0 || strconv.FormatUint(roomID, 10) != roomText || len(request.URL.Query()) != 1 || len(request.URL.Query()["ticket"]) != 1 {
		http.Error(writer, "invalid request", http.StatusBadRequest)
		return
	}
	origin := request.Header.Get("Origin")
	proof, err := manager.Tickets.consume(request.URL.Query().Get("ticket"), roomID, origin)
	if err != nil {
		http.Error(writer, "invalid ticket", http.StatusUnauthorized)
		return
	}
	userID := strconv.FormatUint(proof.identity.UserID, 10)
	if status := manager.reserveConnection(request.Context(), userID); status != 0 {
		writer.Header().Set("Retry-After", "1")
		http.Error(writer, "connection capacity exceeded", status)
		return
	}
	// 登记成功即可归还这个账号的握手名额。已入房的连接持续占用总配额，直到读写循环都退出。
	defer manager.freeConnection()
	reserved := true
	// 握手中途失败时归还账号握手标记，成功登记后由正常路径提前归还。
	defer func() {
		if reserved {
			manager.endHandshake(userID)
		}
	}()

	check, cancel := context.WithTimeout(request.Context(), time.Second)
	session, err := manager.rooms.ActiveSession(check, roomID)
	cancel()
	if errors.Is(err, room.ErrUnavailable) {
		http.Error(writer, "room check unavailable", http.StatusServiceUnavailable)
		return
	}
	if err != nil || session.ID != proof.sessionID {
		http.Error(writer, "room closed", http.StatusConflict)
		return
	}
	connectionID, err := uuid.NewRandom()
	if err != nil {
		http.Error(writer, "connection unavailable", http.StatusServiceUnavailable)
		return
	}
	// 升级握手时再次检查 Origin 与票据绑定来源一致。
	remaining := time.Until(deadlineOf(join))
	if remaining <= 0 {
		http.Error(writer, "connection admission timeout", http.StatusServiceUnavailable)
		return
	}
	upgrader := websocket.Upgrader{HandshakeTimeout: min(3*time.Second, remaining), CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == proof.origin }}
	socket, err := upgrader.Upgrade(writer, request, nil)
	if err != nil {
		return
	}
	client := manager.newConnection(socket)
	// WebSocket 升级期间主播可能已经关播。重新核对场次后才允许新窗口接管旧观看。
	if err := manager.beginRoomRead(request.Context()); err != nil {
		endSocket(join, socket, "ownership_unavailable")
		return
	}
	check, cancel = context.WithTimeout(request.Context(), time.Second)
	active, err := manager.rooms.ActiveSession(check, roomID)
	cancel()
	if manager.stopping.Load() || err != nil || active.ID != session.ID {
		manager.endRoomRead()
		reason := "room_closed"
		if errors.Is(err, room.ErrUnavailable) {
			reason = "ownership_unavailable"
		}
		endSocket(join, socket, reason)
		return
	}
	owner := ownershipRecord{UserID: userID, InstanceID: manager.instanceID, ConnectionID: connectionID.String(),
		RoomID: roomText, SessionID: strconv.FormatUint(session.ID, 10), WatchID: proof.watch.watchID, RunID: proof.watch.runID, Active: true}
	confirmed, previous, deadline, err := manager.ownership.claim(request.Context(), owner, proof)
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
		endSocket(join, socket, reason)
		return
	}
	client.leaseUntil = deadline
	client.authUntil = proof.identity.ExpiresAt
	// 停机与最终登记共用短临界区，异步关闭不能漏掉刚登记的连接。
	manager.admission.Lock()
	if manager.stopping.Load() || join.Err() != nil {
		manager.admission.Unlock()
		manager.endRoomRead()
		manager.ownership.release(join, confirmed)
		_ = socket.Close()
		return
	}
	member := manager.activate(roomID, session.ID, confirmed, client)
	manager.admission.Unlock()
	manager.endRoomRead()
	manager.endHandshake(userID)
	reserved = false
	joined := false
	defer func() {
		if joined {
			manager.ownership.release(manager.cleanupContext(), confirmed)
		} else {
			manager.ownership.release(join, confirmed)
		}
	}()
	if previous.InstanceID != manager.instanceID {
		manager.ownership.notifyReplacement(join, previous)
	}
	initial := manager.roomState(request.Context(), roomID, session.ID, client.probe != nil)
	if join.Err() != nil {
		manager.deactivate(member, "join_timeout")
		_ = socket.Close()
		return
	}
	// 注册之后的增量已在有界连接队列中，首屏仍由唯一写协程最先发送。
	writerDone := make(chan struct{})
	initialWritten := make(chan error, 1)
	// 唯一写循环退出后摘除成员、发送关闭原因，并通知读循环收尾。
	go func() {
		defer close(writerDone)
		client.writeLoop(initial, deadlineOf(join), initialWritten)
		manager.deactivate(member, "peer_closed")
		// 跳过业务队列发送关闭原因，队列满时同样可以尝试通知。
		endSocket(manager.cleanupContext(), socket, client.endReason)
		if client.probe != nil {
			client.expireProbe(time.Now(), true)
		}
	}()
	select {
	case err := <-initialWritten:
		cancelJoin()
		if err == nil {
			joined = true
			manager.readMessages(client, proof)
		} else {
			// 首屏失败时立即打断写协程收尾，不能另加一次关闭通知的等待。
			_ = socket.Close()
		}
	case <-join.Done():
		client.stop("join_timeout")
		_ = socket.Close()
	}
	manager.deactivate(member, "peer_closed")
	<-writerDone
}

// deadlineOf 读取本模块已保证有截止时间的接入 Context。
func deadlineOf(ctx context.Context) time.Time { deadline, _ := ctx.Deadline(); return deadline }

// readMessages 在握手和首屏写协程建立后运行，负责单连接读帧、准入和接受确认。
func (manager *Manager) readMessages(client *connection, proof ticket) {
	socket := client.socket
	socket.SetReadLimit(8 * 1024)
	// 每次设置读期限时同时考虑心跳窗口、账号有效期和连接租约。
	deadline := func() time.Time {
		next := time.Now().Add(60 * time.Second)
		if proof.identity.ExpiresAt.Before(next) {
			return proof.identity.ExpiresAt
		}
		return next
	}
	if err := socket.SetReadDeadline(deadline()); err != nil {
		return
	}
	// Gorilla 在读循环收到控制 Pong 时刷新读期限，期限同时受登录到期约束。
	socket.SetPongHandler(func(string) error { return socket.SetReadDeadline(deadline()) })
	sessionText := strconv.FormatUint(proof.sessionID, 10)
	var lastPing time.Time
	for {
		kind, payload, err := socket.ReadMessage()
		if err != nil {
			return
		}
		if kind != websocket.TextMessage || !utf8.Valid(payload) {
			return
		}
		var input frame
		decoder := json.NewDecoder(bytes.NewReader(payload))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			return
		}
		var extra any
		if decoder.Decode(&extra) != io.EOF || input.Version != 1 || input.SessionID != sessionText {
			return
		}
		if manager.stopping.Load() || !client.accepting() {
			return
		}
		switch input.Type {
		case "PING", "DELIVERY_RECEIPT":
			client.handleDeliveryControl(input, &lastPing)
			continue
		case "DANMAKU":
			manager.receiveDanmaku(client, proof, input)
			continue
		case "LIKE":
			if !manager.receiveLike(client, proof, input) {
				return
			}
		default:
			return
		}
	}
}

// DetachRoom 在关房准入区内摘除旧场次，写循环收到退出信号后关闭 Socket。
func (manager *Manager) DetachRoom(roomID uint64) {
	if roomID == 0 {
		return
	}
	manager.detachRooms(roomID, "room_closed")
}

// Close 兼容本地独立使用；常驻 API 使用共享退出预算调用 CloseContext。
func (manager *Manager) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = manager.CloseContext(ctx)
}

// StopAdmission 禁止新的连接、场次变更与互动，在途操作仍由各自所有者收尾。
func (manager *Manager) StopAdmission() {
	manager.admission.Lock()
	manager.stopping.Store(true)
	manager.available.Store(false)
	manager.state.Store("RECOVERING")
	manager.admissionChangedLocked()
	manager.admission.Unlock()
	if service := manager.danmaku.Load(); service != nil {
		service.SetHealthy(false)
	}
}

// cleanupContext 让连接条件清理使用同一个退出预算；接入失败仍使用接入预算。
func (manager *Manager) cleanupContext() context.Context {
	manager.admission.Lock()
	defer manager.admission.Unlock()
	if manager.cleanupCtx != nil {
		return manager.cleanupCtx
	}
	return manager.dispatchCtx
}

// CloseContext 只启动一个真实关闭任务；观察超时不代表后台 Wait 已经结束。
func (manager *Manager) CloseContext(ctx context.Context) error {
	manager.closeOnce.Do(func() {
		manager.StopAdmission()
		manager.admission.Lock()
		manager.cleanupCtx = ctx
		manager.admission.Unlock()
		manager.dispatchCancel()
		go func() {
			manager.detachRooms(0, "shutdown")
			manager.dispatchWait.Wait()
			manager.connectionWait.Wait()
			for {
				manager.admission.Lock()
				if manager.roomReaders == 0 && !manager.roomChanging {
					manager.admission.Unlock()
					break
				}
				changed := manager.admissionChanged
				manager.admission.Unlock()
				<-changed
			}
			close(manager.closeDone)
		}()
	})
	select {
	case <-manager.closeDone:
		return nil
	case <-ctx.Done():
		manager.presenceMu.Lock()
		remaining := manager.heldConnections
		manager.presenceMu.Unlock()
		manager.admission.Lock()
		readers, changing := manager.roomReaders, manager.roomChanging
		manager.admission.Unlock()
		return fmt.Errorf("realtime connections=%d admitted=%d room_changing=%t: %w", remaining, readers, changing, ctx.Err())
	}
}

// Done 只在连接、分发与已准入操作全部结束后关闭，供依赖所有者判断能否释放资源。
func (manager *Manager) Done() <-chan struct{} { return manager.closeDone }
