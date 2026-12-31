package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxAttempts = 10
	retryDelay  = 2 * time.Second
	pingTimeout = 2 * time.Second
)

func NewConnection(ctx context.Context, connStr string) (*pgxpool.Pool, error) {

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, err
	}
	var connErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		delay := retryDelay
		if attempt == 0 {
			delay = 0 * time.Second
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, ctx.Err()
		case <-time.After(delay):
			pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
			if connErr = pool.Ping(pingCtx); connErr == nil {
				cancel()
				return pool, nil
			}
			cancel()
		}
	}
	pool.Close()
	return nil, fmt.Errorf("failed to connect after %d attempts: %v", maxAttempts, connErr)
}
