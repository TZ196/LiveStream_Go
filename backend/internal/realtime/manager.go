package realtime

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZ196/LiveStream_Go/backend/internal/danmaku"
	"github.com/TZ196/LiveStream_Go/backend/internal/likes"
	"github.com/TZ196/LiveStream_Go/backend/internal/room"
	"github.com/TZ196/LiveStream_Go/backend/internal/user"
	"github.com/google/uuid"
)

// Manager 由 API 持有，协调接入、场次目录和停机。每条连接持有自己的读写状态。
type Manager struct {
	// 握手配置在 API 开始监听前组装。
	Tickets         *Tickets
	rooms           *room.Service
	users           *user.Repository
	instanceID      string
	ownership       *ownershipStore
	connectionLimit int
	joinTimeout     time.Duration

	// 全局准入协调场次变更、互动暂停和停机。外部 I/O 在临界区之外执行。
	admission        sync.Mutex
	roomChanges      roomMutex
	roomReaders      int
	roomChanging     bool
	admissionChanged chan struct{}
	stopping         atomic.Bool
	cleanupCtx       context.Context // admission 保护，关闭时切换到进程总预算。

	// 点赞发布计数由 likeAdmission 保护，恢复和提交等待同一份在途状态。
	likeService      *likes.Service
	likeAdmission    sync.Mutex
	publishing       int
	publishesChanged chan struct{}
	current          atomic.Pointer[projectionState]
	state            atomic.Value // CHECKING、READY、RECOVERING、BLOCKED；只存 string。
	available        atomic.Bool
	likesEnabled     atomic.Bool

	// 弹幕的准入状态由自己的 Service 维护。
	danmaku atomic.Pointer[danmaku.Service]

	// presence 持有有效账号和实际名额。场次目录锁只保护 sessionID 到 audience 的映射。
	presence    presenceState
	audiencesMu sync.RWMutex
	audiences   map[uint64]*audience
	metrics     *deliveryMetrics
	connections atomic.Uint64 // 已创建的连接序号，用于投递采样。

	dispatchCtx    context.Context
	dispatchCancel context.CancelFunc
	dispatchWait   sync.WaitGroup
	connectionWait sync.WaitGroup
	closeOnce      sync.Once
	closeDone      chan struct{}
}

// NewManager 建立共享连接管理器，互动能力在开始监听前分别挂接。
func NewManager(rooms *room.Service, users *user.Repository) *Manager {
	manager := &Manager{
		Tickets:     NewTickets(),
		rooms:       rooms,
		users:       users,
		instanceID:  uuid.NewString(),
		joinTimeout: 6 * time.Second,
		audiences:   make(map[uint64]*audience),
		presence: presenceState{
			members:    make(map[string]*roomMember),
			handshakes: make(map[string]struct{}),
		},
		roomChanges:      make(roomMutex, 1),
		admissionChanged: make(chan struct{}),
		publishesChanged: make(chan struct{}),
		closeDone:        make(chan struct{}),
	}
	manager.current.Store(&projectionState{generation: 1})
	manager.state.Store("BLOCKED")
	manager.dispatchCtx, manager.dispatchCancel = context.WithCancel(context.Background())
	manager.metrics = newDeliveryMetrics(manager)
	return manager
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
		go manager.finishShutdown()
	})
	select {
	case <-manager.closeDone:
		return nil
	case <-ctx.Done():
		manager.presence.mu.Lock()
		remaining := manager.presence.heldConnections
		manager.presence.mu.Unlock()
		manager.admission.Lock()
		readers, changing := manager.roomReaders, manager.roomChanging
		manager.admission.Unlock()
		return fmt.Errorf("realtime connections=%d admitted=%d room_changing=%t: %w", remaining, readers, changing, ctx.Err())
	}
}

// finishShutdown 在后台等待已准入操作真正退出，完成信号也供超时后的调用者观察。
func (manager *Manager) finishShutdown() {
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
}

// Done 只在连接、分发与已准入操作全部结束后关闭，供依赖所有者判断能否释放资源。
func (manager *Manager) Done() <-chan struct{} { return manager.closeDone }
