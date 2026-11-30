package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// 公共帧只编码一次。采样连接发送总数时才复制这个信封并记录本连接的入队时刻。
type outbound struct {
	payload []byte
	total   *likeUpdate
	queued  time.Time
}

// encodeFrame 为业务数据增加版本与消息类型，编码成统一 WebSocket 帧。
func encodeFrame(kind string, data any) ([]byte, error) {
	// 公共信封把业务载荷包装为带版本和类型的 WebSocket 消息。
	return json.Marshal(struct {
		Version int    `json:"version"`
		Type    string `json:"type"`
		Data    any    `json:"data"`
	}{1, kind, data})
}

// connection 持有一个真实 Socket、发送队列、关闭信号以及身份和归属租期。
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
	c := &connection{socket: socket, send: make(chan *outbound, 128), done: make(chan struct{}), metrics: m.metrics, leaseChanged: make(chan struct{}, 1)}
	if (m.connections.Add(1)-1)%64 == 0 {
		c.probe = &deliveryProbe{}
	}
	return c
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

// closeCode 将连接关闭原因转换为前端能够识别的 WebSocket 关闭码。
func closeCode(reason string) int {
	switch reason {
	case "replaced":
		return 4009
	case "watch_expired":
		return 4010
	case "auth_expired":
		return 4001
	case "room_closed":
		return 4004
	case "shutdown":
		return websocket.CloseServiceRestart
	case "lease_expired", "ownership_unavailable", "queue_full", "write_timeout", "join_timeout":
		return websocket.CloseTryAgainLater
	default:
		return 0
	}
}

// endSocket 在剩余预算内尽力通知关闭原因；期限耗尽则直接释放 Socket。
func endSocket(ctx context.Context, socket *websocket.Conn, reason string) {
	deadline := time.Now().Add(200 * time.Millisecond)
	if remaining, ok := ctx.Deadline(); ok && remaining.Before(deadline) {
		deadline = remaining
	}
	if code := closeCode(reason); code != 0 && ctx.Err() == nil && deadline.After(time.Now()) {
		_ = socket.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), deadline)
	}
	_ = socket.Close()
}

// offer 在持有 delivery 时执行；队列满只唤醒已有写协程，不等待 socket.Close。
func (c *connection) offer(msg *outbound) bool {
	if !c.acceptingLocked() {
		return false
	}
	if c.probe != nil {
		c.metrics.depth.Observe(float64(len(c.send)))
		if msg.total != nil {
			copy := *msg
			copy.queued = time.Now()
			msg = &copy
		}
	}
	select {
	case c.send <- msg:
		return true
	default:
		c.stopLocked("queue_full")
		return false
	}
}

// enqueue 持连接投递锁尝试入队一帧，队列满时停用该连接。
func (c *connection) enqueue(payload []byte) {
	c.delivery.Lock()
	c.offer(&outbound{payload: payload})
	c.delivery.Unlock()
}

// 每个收件人在自己的投递锁内核对场次和可用性。慢连接与关房都不计为投递成功。
func (m *Manager) sendRoomFrame(view *audience, clients []*connection, msg *outbound, available bool) (int, time.Time) {
	var last time.Time
	count := 0
	for _, c := range clients {
		c.delivery.Lock()
		if !view.closed.Load() && m.available.Load() == available && c.offer(msg) {
			count++
			if msg.total != nil {
				last = time.Now()
			}
		}
		c.delivery.Unlock()
	}
	return count, last
}

// writeLoop 独占常规写入。退出后由同一协程从房间摘除连接，再关闭 Socket。
func (c *connection) writeLoop(initial []byte, joinDeadline time.Time, initialWritten chan<- error) {
	reason := "peer_closed"
	joining := true
	// 写循环任一路径退出时都停用连接，并保留本次关闭原因。
	defer func() { c.stop(reason) }()
	// 写循环通过此函数设置最短有效期限，串行发送数据或 Ping 帧。
	write := func(kind int, data []byte) bool {
		if !c.accepting() {
			return false
		}
		deadline := time.Now().Add(5 * time.Second)
		if joining && joinDeadline.Before(deadline) {
			deadline = joinDeadline
		}
		if lease := c.leaseDeadline(); lease.Before(deadline) {
			deadline = lease
		}
		if err := c.socket.SetWriteDeadline(deadline); err != nil {
			reason = "write_error"
			return false
		}
		err := c.socket.WriteMessage(kind, data)
		if err == nil {
			return true
		}
		reason = "write_error"
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			reason = "write_timeout"
		}
		return false
	}
	if !write(websocket.TextMessage, initial) {
		initialWritten <- errors.New("首屏发送失败")
		return
	}
	joining = false
	initialWritten <- nil
	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	lease := time.NewTimer(time.Until(c.leaseDeadline()))
	defer lease.Stop()
	for {
		select {
		case <-c.done:
			return
		default:
		}
		select {
		case msg := <-c.send:
			data := msg.payload
			if !msg.queued.IsZero() {
				data = c.stampSample(msg)
			}
			if !write(websocket.TextMessage, data) {
				return
			}
			if !msg.queued.IsZero() {
				c.metrics.written.Observe(time.Since(msg.queued).Seconds())
			}
		case <-ping.C:
			if c.probe != nil {
				c.expireProbe(time.Now(), false)
			}
			if !write(websocket.PingMessage, nil) {
				return
			}
		case <-c.leaseChanged:
			lease.Reset(time.Until(c.leaseDeadline()))
		case <-lease.C:
			if !c.accepting() {
				return
			}
			lease.Reset(time.Until(c.leaseDeadline()))
		case <-c.done:
			return
		}
	}
}
