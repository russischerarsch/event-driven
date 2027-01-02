package workers

import (
	"context"
	"log"
	"time"
)

const (
	setTimeout    = 3 * time.Second
	resetInterval = 10 * time.Second
)

func ReadyMsgSetter(ctx context.Context, repository Repository) error {
	ticker := time.NewTicker(resetInterval)
	defer ticker.Stop()

	for {
		setCtx, cancel := context.WithTimeout(ctx, setTimeout)
		err := repository.SetStatusReady(setCtx)
		cancel()

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			log.Printf("set status ready: %v", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
