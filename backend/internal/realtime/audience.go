package realtime

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
)

// 每个有观众的场次拥有独立状态。roomID 不变，closed 关闭后不再复用。
// mu 保护本场观众与待发快照，board.mu 保护榜单缓存。
// recent 与 recentOrder 由本场弹幕分发协程独占，在线人数版本和待推送标记由 Manager.presence.mu 保护。
type audience struct {
	mu          roomMutex
	closed      atomic.Bool
	roomID      uint64
	dispatch    chan danmakuDelivery
	done        chan struct{}
	closeOnce   sync.Once
	recent      map[string]danmaku.Event
	recentOrder []string
	clients     map[*connection]struct{}
	revision    int64
	pending     *likeUpdate
	// 抓取指标时只读这三个时间点，即使场次锁被长时间持有也能观察到积压。
	pendingSince   atomic.Pointer[time.Time]
	sendingSince   atomic.Pointer[time.Time]
	boardSince     atomic.Pointer[time.Time]
	pauseNotified  bool
	people         map[string]*personalUpdate
	dirtyPeople    map[string]*personalUpdate
	board          publicBoard
	wantedBoard    int64
	sentBoard      int64
	lastTop        []BoardRow
	onlineRevision uint64 // 在线变更由 Manager.presence.mu 保护。
	onlineDirty    bool
}

// 容量为一的令牌用于互斥，消费路径可在业务期限到达时退出等待。
type roomMutex chan struct{}

// Lock 等待并取得场次互斥令牌，供必须完成的短临界区使用。
func (mu roomMutex) Lock() { mu <- struct{}{} }

// Unlock 归还当前持有的场次互斥令牌。
func (mu roomMutex) Unlock() { <-mu }

// TryLock 尝试立即取得场次锁，供允许留到下一周期的合并推送使用。
func (mu roomMutex) TryLock() bool {
	select {
	case mu <- struct{}{}:
		return true
	default:
		return false
	}
}

// LockContext 在调用方期限内等待场次锁，取消时退出并归还可能已取得的令牌。
func (mu roomMutex) LockContext(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case mu <- struct{}{}:
		// 令牌与取消同时就绪时仍遵守调用方的期限。
		if err := ctx.Err(); err != nil {
			mu.Unlock()
			return err
		}
		return nil
	}
}

// newAudience 创建单个场次的观众集合、有界弹幕队列及点赞合并状态。
func newAudience(roomID uint64) *audience {
	return &audience{
		mu:          make(roomMutex, 1),
		roomID:      roomID,
		dispatch:    make(chan danmakuDelivery, 128),
		done:        make(chan struct{}),
		recent:      make(map[string]danmaku.Event),
		clients:     make(map[*connection]struct{}),
		people:      make(map[string]*personalUpdate),
		dirtyPeople: make(map[string]*personalUpdate),
	}
}

// lookup 在目录读锁下查找指定直播场次的本机观众状态。
func (manager *Manager) lookup(sessionID uint64) *audience {
	manager.audiencesMu.RLock()
	defer manager.audiencesMu.RUnlock()
	return manager.audiences[sessionID]
}

// roomList 复制当前场次目录，供后台任务释放目录锁后逐场处理。
func (manager *Manager) roomList() map[uint64]*audience {
	manager.audiencesMu.RLock()
	defer manager.audiencesMu.RUnlock()
	return maps.Clone(manager.audiences)
}

// copyClients 复制连接引用供锁外分发，调用方负责保护原连接集合。
func copyClients(clients map[*connection]struct{}) []*connection {
	list := make([]*connection, 0, len(clients))
	for client := range clients {
		list = append(list, client)
	}
	return list
}

// 先封闭旧对象，再按指针移除目录项，延迟的清理不能删除同场次的新对象。
func (manager *Manager) remove(sessionID uint64, view *audience) {
	manager.audiencesMu.Lock()
	if manager.audiences[sessionID] == view {
		delete(manager.audiences, sessionID)
	}
	manager.audiencesMu.Unlock()
}

// 调用方持有 admission，关房、停机和恢复不会在登记途中变更准入。
// 最后一个观众仍可能同时退出，遇到旧对象则重新查找。
func (manager *Manager) register(roomID, sessionID uint64, userID string, client *connection) *audience {
	for {
		view := manager.lookup(sessionID)
		if view == nil || view.closed.Load() {
			manager.audiencesMu.Lock()
			view = manager.audiences[sessionID]
			if view == nil || view.closed.Load() {
				view = newAudience(roomID)
				manager.audiences[sessionID] = view
				manager.dispatchWait.Add(1)
				go manager.dispatchDanmaku(view)
			}
			manager.audiencesMu.Unlock()
		}

		view.mu.Lock()
		if view.closed.Load() {
			view.mu.Unlock()
			continue
		}
		view.clients[client] = struct{}{}
		person := view.people[userID]
		if person == nil {
			person = &personalUpdate{clients: make(map[*connection]struct{})}
			view.people[userID] = person
		}
		person.clients[client] = struct{}{}
		view.mu.Unlock()
		return view
	}
}

// removeClient 从场次中移除连接与对应用户，最后一人离开时停止并移除该场状态。
func (manager *Manager) removeClient(sessionID uint64, view *audience, userID string, client *connection) {
	view.mu.Lock()
	delete(view.clients, client)
	person := view.people[userID]
	if person != nil {
		delete(person.clients, client)
		if len(person.clients) == 0 {
			delete(view.people, userID)
			delete(view.dirtyPeople, userID)
		}
	}
	empty := len(view.clients) == 0
	if empty {
		view.stop()
	}
	view.mu.Unlock()
	if empty {
		manager.remove(sessionID, view)
	}
}

// DetachRoom 在关房准入区内摘除旧场次，写循环收到退出信号后关闭 Socket。
func (manager *Manager) DetachRoom(roomID uint64) {
	if roomID == 0 {
		return
	}
	manager.detachRooms(roomID, "room_closed")
}

// 摘除期间不嵌套目录锁与房间锁。写循环负责物理断开。
func (manager *Manager) detachRooms(roomID uint64, reason string) {
	manager.presence.mu.Lock()
	defer manager.presence.mu.Unlock()
	for id, view := range manager.roomList() {
		if roomID != 0 && view.roomID != roomID {
			continue
		}
		view.mu.Lock()
		view.stop()
		clients := copyClients(view.clients)
		for userID := range view.people {
			if member := manager.presence.members[userID]; member != nil && member.view == view {
				delete(manager.presence.members, userID)
			}
		}
		view.mu.Unlock()
		for _, client := range clients {
			client.stop(reason)
		}
		manager.markOnlineChanged(view)
		manager.remove(id, view)
	}
}

// stop 将场次标记为关闭并一次性唤醒等待其结束的分发任务。
func (view *audience) stop() {
	view.closed.Store(true)
	// 结束信号只关闭一次，使重复的关播和最后观众退出都可安全收尾。
	view.closeOnce.Do(func() { close(view.done) })
}
