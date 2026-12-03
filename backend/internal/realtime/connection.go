package realtime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

// connection 持有一个 Socket 和有界发送队列。delivery 串行协调入队、停用和续租，写循环独占业务写入。
type connection struct {
	socket       *websocket.Conn
	send         chan *outbound
	done         chan struct{}
	delivery     sync.Mutex
	metrics      *deliveryMetrics
	probe        *deliveryProbe
	endReason    string
	leaseUntil   time.Time
	authUntil    time.Time
	leaseChanged chan struct{}
}

// newConnection 为新 Socket 建立有界发送队列，并按固定比例启用投递延迟采样。
func (m *Manager) newConnection(socket *websocket.Conn) *connection {
	c := &connection{
		socket:       socket,
		send:         make(chan *outbound, 128),
		done:         make(chan struct{}),
		metrics:      m.metrics,
		leaseChanged: make(chan struct{}, 1),
	}
	if (m.connections.Add(1)-1)%64 == 0 {
		c.probe = &deliveryProbe{}
	}
	return c
}

// frame 定义浏览器上行帧的协议版本、类型、场次、请求编号与业务载荷。
type frame struct {
	Version   int             `json:"version"`
	Type      string          `json:"type"`
	SessionID string          `json:"session_id"`
	RequestID string          `json:"request_id"`
	Data      json.RawMessage `json:"data"`
}

// runConnection 在有效归属登记后发送首屏，读写两侧都结束才释放归属与连接名额。
func (manager *Manager) runConnection(join context.Context, cancelJoin context.CancelFunc, member *roomMember, previous ownershipRecord, proof ticket) {
	client := member.client
	socket := client.socket
	joined := false
	defer func() {
		if joined {
			manager.ownership.release(manager.cleanupContext(), member.owner)
		} else {
			manager.ownership.release(join, member.owner)
		}
	}()
	if previous.InstanceID != manager.instanceID {
		manager.ownership.notifyReplacement(join, previous)
	}
	initial := manager.roomState(join, proof.roomID, proof.sessionID, client.probe != nil)
	if join.Err() != nil {
		manager.deactivate(member, "join_timeout")
		_ = socket.Close()
		return
	}
	// 注册之后的增量已在有界连接队列中，首屏仍由唯一写协程最先发送。
	writerDone := make(chan struct{})
	initialWritten := make(chan error, 1)
	go manager.writeConnection(member, initial, deadlineOf(join), initialWritten, writerDone)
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

// writeConnection 是该 Socket 的唯一业务写协程。退出时摘除成员并通知读侧收尾。
func (manager *Manager) writeConnection(member *roomMember, initial []byte, joinDeadline time.Time, initialWritten chan<- error, done chan<- struct{}) {
	defer close(done)
	client := member.client
	client.writeLoop(initial, joinDeadline, initialWritten)
	manager.deactivate(member, "peer_closed")
	// 跳过业务队列发送关闭原因，慢连接队列已满时也可尝试通知。
	endSocket(manager.cleanupContext(), client.socket, client.endReason)
	if client.probe != nil {
		client.expireProbe(time.Now(), true)
	}
}

// readMessages 在握手和首屏写协程建立后运行，负责单连接读帧、准入和接受确认。
func (manager *Manager) readMessages(client *connection, proof ticket) {
	socket := client.socket
	socket.SetReadLimit(8 * 1024)
	// 每次设置读期限时同时考虑心跳窗口和账号有效期；写循环独立监听租约。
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

// 调用方持有 delivery。首次关闭立即禁止任何新入队，物理关闭交给连接的读写协程。
func (c *connection) stopLocked(reason string) {
	select {
	case <-c.done:
	default:
		c.endReason = reason
		close(c.done)
		c.metrics.closes.WithLabelValues(reason).Inc()
	}
}

// stop 在投递锁保护下停用连接，使并发退出路径可以重复调用。
func (c *connection) stop(reason string) {
	c.delivery.Lock()
	c.stopLocked(reason)
	c.delivery.Unlock()
}

// acceptingLocked 检查关闭、身份到期与租约到期状态，调用方须持有连接投递锁。
func (c *connection) acceptingLocked() bool {
	select {
	case <-c.done:
		return false
	default:
	}
	now := time.Now()
	if !c.authUntil.IsZero() && !c.authUntil.After(now) {
		c.stopLocked("auth_expired")
		return false
	}
	if !c.leaseUntil.IsZero() && !c.leaseUntil.After(now) {
		c.stopLocked("lease_expired")
		return false
	}
	return true
}

// 业务帧准入和连接停用用同一把短锁。通过后，在途发布可按原场次完成。
func (c *connection) accepting() bool {
	c.delivery.Lock()
	defer c.delivery.Unlock()
	return c.acceptingLocked()
}

// leaseDeadline 在投递锁保护下读取当前连接的归属租约截止时间。
func (c *connection) leaseDeadline() time.Time {
	c.delivery.Lock()
	defer c.delivery.Unlock()
	return c.leaseUntil
}

// extendLease 更新确认后的租期并通知写循环重新设置到期定时器。
func (c *connection) extendLease(deadline time.Time) {
	c.delivery.Lock()
	defer c.delivery.Unlock()
	if !c.acceptingLocked() {
		return
	}
	if c.authUntil.Before(deadline) {
		deadline = c.authUntil
	}
	if !deadline.After(c.leaseUntil) {
		return
	}
	c.leaseUntil = deadline
	select {
	case c.leaseChanged <- struct{}{}:
	default:
	}
}
