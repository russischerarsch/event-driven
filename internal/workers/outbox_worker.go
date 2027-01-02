package workers

import (
	"context"
	"encoding/json"
	"errors"
	"event-driven/internal/domain"
	"log"
	"time"
)

type Producer interface {
	Send(ctx context.Context, key, value []byte) error
	Close() error
}

const (
	sendInterval  = 1 * time.Second
	getMsgTimeout = 15 * time.Second
	sendTimeout   = 5 * time.Second
	sendRetry     = 3 * time.Second
	sentSt        = "sent"
	failedSt      = "failed"
	maxAttempts   = 3
	lastAttempt   = 2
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
	getCtx, cancel := context.WithTimeout(ctx, getMsgTimeout)
	defer cancel()
	msg, err := repository.GetMessage(getCtx)
	if err != nil {
		return err
	}
	sendToTopic(ctx, repository, writer, msg)
	err = repository.SetMessageStatus(ctx, msg.TaskID, sentSt)
	if err != nil {
		return err
	}
	return nil
}

func sendToTopic(ctx context.Context, repository Repository, writer Producer, msg domain.Message) error {
	key, err := json.Marshal(msg.UserID)
	if err != nil {
		return err
	}
	value, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	var sendErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		sendCtx, cancel := context.WithTimeout(ctx, sendTimeout)
		if sendErr = writer.Send(sendCtx, key, value); sendErr == nil {
			cancel()
			return nil
		}
		cancel()
		if attempt == lastAttempt {
			setFailedStatus(ctx, msg.TaskID, repository)
			return sendErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-time.After(sendRetry):
			continue
		}
	}
	return sendErr
}

func setFailedStatus(ctx context.Context, taskID int, repository Repository) {
	stCtx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if stErr := repository.SetMessageStatus(stCtx, taskID, failedSt); stErr != nil {
		log.Printf("change status to failed: %v", stErr)
	}
}
