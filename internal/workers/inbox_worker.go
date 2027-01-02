package workers

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	lastRetry     = 2
	retryTimeout  = 1 * time.Second
	backoff       = 7 * time.Second
	handleSleep   = 1 * time.Second
	handleTimeout = 5 * time.Second
	dlqTimeout    = 5 * time.Second
)

func RunReadWorker(
	ctx context.Context,
	reader Consumer,
	DLQWriter dlqProducer,
	svc Service,
) error {
	for {
		msg, err := reader.Run(ctx)
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryTimeout):
				continue
			}
		}
		if err := handleMessageConsumer(ctx, msg, svc); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("handle, partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
			if err := SendToDLQ(ctx, msg, DLQWriter); err != nil {
				return fmt.Errorf("send to DLQ: %w", err)
			}
		}
		if err := reader.Commit(ctx, msg); err != nil {
			log.Printf("commit message: %v", err)
		}
	}
}

func SendToDLQ(ctx context.Context, msg kafka.Message, writer dlqProducer) error {
	var delay time.Duration
	var dlqErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		sendCtx, cancel := context.WithTimeout(ctx, dlqTimeout)
		if dlqErr = writer.Send(sendCtx, msg.Key, msg.Value); dlqErr == nil {
			cancel()
			return nil
		}
		if attempt == maxAttempts-1 {
			break
		}
		cancel()
		delay += backoff
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			continue
		}
	}
	return dlqErr
}

func handleMessageConsumer(ctx context.Context, msg kafka.Message, svc Service) error {
	var handleErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		handleCtx, cancel := context.WithTimeout(ctx, handleTimeout)
		if handleErr = svc.HandleMsg(handleCtx, msg); handleErr == nil {
			cancel()
			return nil
		}
		cancel()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(handleSleep):
			continue
		}
	}
	return handleErr
}
