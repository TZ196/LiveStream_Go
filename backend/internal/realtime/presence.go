package realtime

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// presenceState 在同一把锁下维护有效账号、握手名额和人数版本。退出中的连接仍占实际配额。
type presenceState struct {
	mu              sync.Mutex
	members         map[string]*roomMember
	handshakes      map[string]struct{}
	heldConnections int
	revision        uint64
}

// roomMember 将当前有效观看归属与本机连接、场次和观众对象关联起来。
type roomMember struct {
	owner     ownershipRecord
	sessionID uint64
	view      *audience
	client    *connection
}

// ConfigureOwnership 在 API 开始监听前设置归属仓库和实际连接配额。
func (m *Manager) ConfigureOwnership(client *redis.Client, connectionLimit int, joinTimeout time.Duration) {
	m.ownership = &ownershipStore{redis: client}
	m.connectionLimit = connectionLimit
	m.joinTimeout = joinTimeout
}

// reserveConnection 和停机共用准入锁。名额从握手开始保留到读写协程退出。
func (m *Manager) reserveConnection(ctx context.Context, userID string) int {
	if err := m.beginRoomRead(ctx); err != nil {
		return 503
	}
	defer m.endRoomRead()
	m.presence.mu.Lock()
	defer m.presence.mu.Unlock()
	if m.stopping.Load() || m.ownership == nil || m.presence.heldConnections >= m.connectionLimit {
		return 503
	}
	if _, pending := m.presence.handshakes[userID]; pending {
		return 429
	}
	m.presence.handshakes[userID] = struct{}{}
	m.presence.heldConnections++
	m.connectionWait.Add(1)
	return 0
}

// endHandshake 释放指定账号的并发握手标记，实际连接继续占用总配额。
func (m *Manager) endHandshake(userID string) {
	m.presence.mu.Lock()
	delete(m.presence.handshakes, userID)
	m.presence.mu.Unlock()
}

// freeConnection 在握手失败或连接读写收尾后归还一个实际连接名额。
func (m *Manager) freeConnection() {
	m.presence.mu.Lock()
	m.presence.heldConnections--
	m.presence.mu.Unlock()
	m.connectionWait.Done()
}

// activate 串行修改账号索引和人数。先停用旧连接，后续 socket 写入不持房间锁。
func (m *Manager) activate(roomID, sessionID uint64, owner ownershipRecord, client *connection) *roomMember {
	m.presence.mu.Lock()
	defer m.presence.mu.Unlock()
	previous := m.presence.members[owner.UserID]
	if previous != nil {
		previous.client.stop("replaced")
	}
	view := m.register(roomID, sessionID, owner.UserID, client)
	// 同场换连接时保留 audience，人数、队列和本场最新广播状态无需重建。
	if previous != nil {
		m.removeClient(previous.sessionID, previous.view, owner.UserID, previous.client)
		if previous.view != view {
			m.markOnlineChanged(previous.view)
		}
	}
	if previous == nil || previous.view != view {
		m.markOnlineChanged(view)
	}
	member := &roomMember{owner: owner, sessionID: sessionID, view: view, client: client}
	m.presence.members[owner.UserID] = member
	return member
}

// deactivate 串行停用一个成员，并从本机有效人数和连接集合中移除。
func (m *Manager) deactivate(member *roomMember, reason string) {
	m.presence.mu.Lock()
	defer m.presence.mu.Unlock()
	m.deactivateLocked(member, reason)
}

// deactivateLocked 核对当前成员仍是本连接后移除，调用方须持有人数锁。
func (m *Manager) deactivateLocked(member *roomMember, reason string) {
	if m.presence.members[member.owner.UserID] != member {
		return
	}
	member.client.stop(reason)
	delete(m.presence.members, member.owner.UserID)
	m.removeClient(member.sessionID, member.view, member.owner.UserID, member.client)
	m.markOnlineChanged(member.view)
}

// markOnlineChanged 推进本机人数版本，并将该场次标记为下轮需要合并推送。
func (m *Manager) markOnlineChanged(view *audience) {
	m.presence.revision++
	view.onlineRevision = m.presence.revision
	view.onlineDirty = true
}

// onlineSnapshot 定义本机场次的有效观看数、实例编号和人数版本。
type onlineSnapshot struct {
	RoomID     string `json:"room_id"`
	SessionID  any    `json:"session_id"`
	Count      int    `json:"online_count"`
	InstanceID string `json:"server_instance_id"`
	Revision   string `json:"presence_revision"`
}

// online 取得人数锁后读取指定房间当前场次的在线快照。
func (m *Manager) online(roomID, sessionID uint64) onlineSnapshot {
	m.presence.mu.Lock()
	defer m.presence.mu.Unlock()
	return m.onlineLocked(roomID, sessionID, m.lookup(sessionID))
}

// onlineLocked 在人数锁保护下读取场次中的有效账号数及相应版本。
func (m *Manager) onlineLocked(roomID, sessionID uint64, view *audience) onlineSnapshot {
	snapshot := onlineSnapshot{RoomID: strconv.FormatUint(roomID, 10), InstanceID: m.instanceID, Revision: strconv.FormatUint(m.presence.revision, 10)}
	if sessionID != 0 {
		snapshot.SessionID = strconv.FormatUint(sessionID, 10)
	}
	if view != nil && !view.closed.Load() {
		view.mu.Lock()
		snapshot.Count = len(view.people)
		view.mu.Unlock()
		snapshot.Revision = strconv.FormatUint(view.onlineRevision, 10)
	}
	return snapshot
}

// flushOnline 清理已失效成员，取得待发人数快照后向各场次连接合并推送。
func (m *Manager) flushOnline() {
	// update 将一次人数快照与固定收件人列表绑定，供释放人数锁后推送。
	type update struct {
		snapshot onlineSnapshot
		clients  []*connection
	}
	var updates []update
	m.presence.mu.Lock()
	// 慢连接可能还困在最后一次写入，已经停用的连接及时退出人数统计。
	for _, member := range m.presence.members {
		if !member.client.accepting() {
			m.deactivateLocked(member, "peer_closed")
		}
	}
	for id, view := range m.roomList() {
		if !view.onlineDirty || view.closed.Load() {
			continue
		}
		view.onlineDirty = false
		snapshot := m.onlineLocked(view.roomID, id, view)
		view.mu.Lock()
		clients := copyClients(view.clients)
		view.mu.Unlock()
		updates = append(updates, update{snapshot, clients})
	}
	m.presence.mu.Unlock()
	for _, changed := range updates {
		raw, _ := encodeFrame("ROOM_ONLINE_UPDATE", changed.snapshot)
		message := &outbound{payload: raw}
		for _, client := range changed.clients {
			client.delivery.Lock()
			client.offer(message)
			client.delivery.Unlock()
		}
	}
}

// RunPresence 合并人数更新。续期和通知各有一个进程级循环，Redis 等待不占用人数推送。
func (m *Manager) RunPresence(ctx context.Context) {
	var background sync.WaitGroup
	// 替换通知独立监听，Redis 等待期间人数推送仍可继续。
	background.Go(func() { m.listenReplacements(ctx) })
	// 租约续期独立定时运行，与通知监听共同受父上下文取消控制。
	background.Go(func() { m.runRenewal(ctx) })
	defer background.Wait()
	online := time.NewTicker(time.Second)
	defer online.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-online.C:
			m.flushOnline()
		}
	}
}

// runRenewal 按租约维护间隔续期当前有效连接，父上下文取消后退出。
func (m *Manager) runRenewal(ctx context.Context) {
	ticker := time.NewTicker(ownerRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.renewConnections(ctx)
		}
	}
}

// listenReplacements 订阅本实例的替换通知，核对完整旧归属后关闭对应连接。
func (m *Manager) listenReplacements(ctx context.Context) {
	pubsub := m.ownership.redis.Subscribe(ctx, replaceChannel(m.instanceID))
	defer pubsub.Close()
	messages := pubsub.Channel(redis.WithChannelSize(64))
	for {
		select {
		case <-ctx.Done():
			return
		case message, ok := <-messages:
			if !ok {
				return
			}
			var previous ownershipRecord
			if json.Unmarshal([]byte(message.Payload), &previous) != nil {
				continue
			}
			m.presence.mu.Lock()
			member := m.presence.members[previous.UserID]
			if member != nil && member.owner == previous {
				m.deactivateLocked(member, "replaced")
			}
			m.presence.mu.Unlock()
		}
	}
}

// renewConnections 复制当前成员快照并分批续租，使 Redis 等待期间可继续处理人数变化。
func (m *Manager) renewConnections(parent context.Context) {
	m.presence.mu.Lock()
	members := make([]*roomMember, 0, len(m.presence.members))
	for _, member := range m.presence.members {
		members = append(members, member)
	}
	m.presence.mu.Unlock()
	for offset := 0; offset < len(members) && parent.Err() == nil; offset += ownerRenewBatch {
		if !m.renewBatch(parent, members[offset:min(offset+ownerRenewBatch, len(members))]) {
			return
		}
	}
}

// renewBatch 批量条件续租，确认成功才延长本地租期，失去归属时停用对应成员。
func (m *Manager) renewBatch(parent context.Context, members []*roomMember) bool {
	ctx, cancel := context.WithTimeout(parent, ownerRedisTimeout)
	defer cancel()
	started := time.Now()
	pipe := m.ownership.redis.Pipeline()
	commands := make([]*redis.Cmd, len(members))
	for i, member := range members {
		owner := member.owner
		if !member.client.accepting() {
			continue
		}
		// 使用 EVAL，Redis 刚重启时也不依赖其内存脚本缓存。
		commands[i] = renewOwner.Eval(ctx, pipe, []string{ownerKey(owner.UserID)}, owner.RunID, owner.InstanceID,
			owner.ConnectionID, owner.Generation, ownerLease.Milliseconds())
	}
	_, err := pipe.Exec(ctx)
	for i, command := range commands {
		if command == nil {
			continue
		}
		result, err := command.Int()
		if err != nil {
			continue
		} // 只在确认续期后延长本地期限。
		member := members[i]
		switch result {
		case 1:
			member.client.extendLease(started.Add(ownerLease))
		case 2:
			m.deactivate(member, "replaced")
		default:
			m.deactivate(member, "watch_expired")
		}
	}
	return err == nil
}
