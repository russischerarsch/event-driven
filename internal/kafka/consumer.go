package kafka

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(cfg KafkaConfig) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: cfg.Brokers,
			GroupID: cfg.GroupID,
			Topic:   cfg.Topic,
		}),
	}
}

const (
	maxAttempts  = 3
	lastRetry    = 2
	retryTimeout = 1 * time.Second
	dlqTimeout   = 1 * time.Second
	backoff      = 7 * time.Second
	handleSleep  = 1 * time.Second
)

func (c *Consumer) Run(
	ctx context.Context,
	handle func(context.Context, kafka.Message) error,
	dlqSend func(context.Context, kafka.Message) error) error {
	for {
		var msg kafka.Message
		var err error

		msg, err = c.reader.FetchMessage(ctx)
		if err != nil {
			log.Printf("fetch message: %v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryTimeout):
				continue
			}
		}

		handleErr := HandleMessage(ctx, msg, handle)

		if handleErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("handle, partition=%d offset=%d: %v", msg.Partition, msg.Offset, handleErr)
			err := SendToDLQ(ctx, msg, dlqSend)
			if err != nil {
				return fmt.Errorf("send to DLQ: %w", err)
			}
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit message: %v", err)
		}

	}
}

func HandleMessage(ctx context.Context, msg kafka.Message, handle func(context.Context, kafka.Message) error) error {
	for attempt := 0; attempt < maxAttempts; attempt++ {
		delay := handleSleep
		if attempt == 0 {
			delay = 0
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			err := handle(ctx, msg)
			if err == nil {
				return nil
			}
			if attempt == lastRetry {
				return err
			}
			log.Printf("handle message: %v", err)
		}
	}
	return nil
}

func SendToDLQ(ctx context.Context, msg kafka.Message, handle func(context.Context, kafka.Message) error) error {
	var delay time.Duration
	for attempt := 0; attempt < maxAttempts; attempt++ {
		delay += backoff
		if attempt == 0 {
			delay = 0
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			if err := handle(ctx, msg); err != nil {
				if attempt == lastRetry {
					return err
				}
				log.Printf("send to DLQ: %v", err)
				continue
			}
			log.Printf("dlq sent successful")
			return nil
		}
	}

	return nil
}

func (c *Consumer) Close() error {
	if err := c.reader.Close(); err != nil {
		return fmt.Errorf("close consumer: %w", err)
	}
	return nil
}
