package workers

import (
	"context"
	"log"
	"time"
)

type Producer interface {
	Send(ctx context.Context, key, value []byte) error
	Close() error
}

const (
	sendInterval = 1 * time.Second
	sendTimeout  = 15 * time.Second
)

func RunWriteWorker(
	ctx context.Context,
	writer Producer,
) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := handleMessage(ctx, writer); err != nil {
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

func handleMessage(ctx context.Context, writer Producer) error {
	chCtx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	return nil
}
