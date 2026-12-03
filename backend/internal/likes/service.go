package likes

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/TZ196/LiveStream_Go/backend/internal/room"
)

// Service 在当前直播场次提交点赞，和实时消费者的投影更新分别运行。
type Service struct {
	rooms    *room.Service
	producer *Producer
}

// NewService 让业务提交和恢复流程共用启动时创建的生产者。
func NewService(rooms *room.Service, producer *Producer) *Service {
	return &Service{rooms: rooms, producer: producer}
}

// Submit 在发布前核对当前场次，并用准入时的投影登记这个编号的首次点赞内容。
// 只有 Broker 确认才返回成功；调用超时仍由调用方持原请求号核对。
func (s *Service) Submit(ctx context.Context, event LikeEvent, initializer *ProjectionInitializer) error {
	roomID, err := strconv.ParseUint(event.RoomID, 10, 64)
	if err != nil {
		return fmt.Errorf("读取点赞事件的房间编号: %w", err)
	}
	session, err := s.rooms.ActiveSession(ctx, roomID)
	if err != nil {
		return err
	}
	if strconv.FormatUint(session.ID, 10) != event.SessionID {
		return errors.New("直播场次已改变")
	}
	if err := initializer.BindRequest(ctx, event); err != nil {
		return err
	}
	return s.producer.PublishLike(ctx, event)
}
