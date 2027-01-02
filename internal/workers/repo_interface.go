package workers

import (
	"context"
	"event-driven/internal/domain"
)

type Repository interface {
	GetMessage(ctx context.Context) (domain.Message, error)
	SetMessageStatus(ctx context.Context, taskID int, status string) error
	SetStatusReady(ctx context.Context) error
}
