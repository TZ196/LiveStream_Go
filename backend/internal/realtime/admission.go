package realtime

import (
	"context"
	"errors"
)

var errAdmissionClosed = errors.New("直播状态暂不允许本次操作")

// admissionChangedLocked 唤醒等待准入状态变化的调用方；调用时必须持有 admission。
func (m *Manager) admissionChangedLocked() {
	close(m.admissionChanged)
	m.admissionChanged = make(chan struct{})
}

// beginRoomRead 登记一次场次读取或连接登记。短锁只保护计数，外部 I/O 在锁外执行。
func (m *Manager) beginRoomRead(ctx context.Context) error {
	for {
		m.admission.Lock()
		if err := ctx.Err(); err != nil {
			m.admission.Unlock()
			return err
		}
		if m.stopping.Load() {
			m.admission.Unlock()
			return errAdmissionClosed
		}
		if !m.roomChanging {
			m.roomReaders++
			m.admission.Unlock()
			return nil
		}
		changed := m.admissionChanged
		m.admission.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// endRoomRead 结束已经登记的操作，最后一个操作退出时唤醒场次变更屏障。
func (m *Manager) endRoomRead() {
	m.admission.Lock()
	m.roomReaders--
	if m.roomReaders == 0 {
		m.admissionChangedLocked()
	}
	m.admission.Unlock()
}

// beginRoomChange 复用场次令牌串行化变更，等待旧读者时不持有全局状态锁。
// 恢复屏障允许不可用状态；普通房间操作必须再次核对点赞和停止状态。
func (m *Manager) beginRoomChange(ctx context.Context, recovery bool) error {
	if err := m.roomChanges.LockContext(ctx); err != nil {
		return err
	}
	m.admission.Lock()
	if !recovery && (m.stopping.Load() || (m.likesEnabled.Load() && !m.available.Load())) {
		m.admission.Unlock()
		m.roomChanges.Unlock()
		return errAdmissionClosed
	}
	m.roomChanging = true
	for m.roomReaders > 0 {
		changed := m.admissionChanged
		m.admission.Unlock()
		select {
		case <-ctx.Done():
			m.UnlockAdmission()
			return ctx.Err()
		case <-changed:
		}
		m.admission.Lock()
	}
	if err := ctx.Err(); err != nil {
		m.admission.Unlock()
		m.UnlockAdmission()
		return err
	}
	m.admission.Unlock()
	return nil
}

// BeginRoomChange 在请求预算内取得场次变更权，成功后必须调用 UnlockAdmission。
func (m *Manager) BeginRoomChange(ctx context.Context) error { return m.beginRoomChange(ctx, false) }

// UnlockAdmission 结束场次变更并重新开放读准入，不释放任何调用方没有获得的令牌。
func (m *Manager) UnlockAdmission() {
	m.admission.Lock()
	m.roomChanging = false
	m.admissionChangedLocked()
	m.admission.Unlock()
	m.roomChanges.Unlock()
}

// beginLikePublish 只登记已准入发布；暂停屏障等待登记归零，而不持锁执行网络调用。
func (m *Manager) beginLikePublish(ctx context.Context) error {
	m.likeAdmission.Lock()
	defer m.likeAdmission.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.available.Load() || m.likeService == nil {
		return errAdmissionClosed
	}
	m.publishing++
	return nil
}

// endLikePublish 只结束本次调用的入队与结果等待，真实 Kafka 在途记录仍由 Drain 跟踪。
func (m *Manager) endLikePublish() {
	m.likeAdmission.Lock()
	m.publishing--
	if m.publishing == 0 {
		close(m.publishesChanged)
		m.publishesChanged = make(chan struct{})
	}
	m.likeAdmission.Unlock()
}

// waitForLikePublishes 在同一预算内等待已准入发布返回；取消不会伪装成排空成功。
func (m *Manager) waitForLikePublishes(ctx context.Context) error {
	for {
		m.likeAdmission.Lock()
		if m.publishing == 0 {
			m.likeAdmission.Unlock()
			return ctx.Err()
		}
		changed := m.publishesChanged
		m.likeAdmission.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}
