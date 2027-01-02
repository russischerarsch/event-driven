package workers

import (
	"context"
	"event-driven/internal/domain"

	"github.com/segmentio/kafka-go"
)

type Repository interface {
	GetMessage(ctx context.Context) (domain.Message, error)
	SetMessageStatus(ctx context.Context, taskID int, status string) error
	SetStatusReady(ctx context.Context) error
}
type Producer interface {
	Send(ctx context.Context, key, value []byte) error
	Close() error
}
type dlqProducer interface {
	Send(ctx context.Context, key, value []byte) error
	Close() error
}
type Consumer interface {
	Run(ctx context.Context) (kafka.Message, error)
	Commit(ctx context.Context, msg kafka.Message) error
	Close() error
}

type Service interface {
	HandleMsg(ctx context.Context, msg kafka.Message) error
}
