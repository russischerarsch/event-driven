package workers

import (
	"context"
	"errors"
	"event-driven/internal/domain"
	"log"
	"time"
)

type Producer interface {
	Send(ctx context.Context, key, value []byte) error
	Close() error
}

type Repository interface {
	GetMessage(ctx context.Context) (domain.Message, error)
	SetMessageStatus(ctx context.Context, taskID int, status string) error
}

const (
	sendInterval = 1 * time.Second
	sendTimeout  = 15 * time.Second
)

func RunWriteWorker(
	ctx context.Context,
	writer Producer,
	repository Repository,
) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := handleMessage(ctx, writer, repository)
		if err == nil {
			continue
		}
		if !errors.Is(err, domain.ErrNoMessagesAvailable) {
			log.Printf("write kafka: %v", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sendInterval):
			continue
		}
	}

}

func handleMessage(ctx context.Context, writer Producer, repository Repository) error {
	chCtx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	return nil
}

func getMessage(ctx context.Context)
