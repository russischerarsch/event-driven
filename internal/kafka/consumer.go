package kafka

import (
	"context"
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
)

func (c *Consumer) Run(
	ctx context.Context,
	handle func(context.Context, kafka.Message) error,
	dlqSend func(context.Context, kafka.Message) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryTimeout):
			msg, err := c.reader.FetchMessage(ctx)
			if err != nil {
				log.Printf("fetch message: %v", err)
				continue
			}
			var dlqErr error
			for attempt := 0; attempt < maxAttempts; attempt++ {

				if attempt == lastRetry {
					if err := dlqSend(ctx, msg); err != nil {
						dlqErr = err
						log.Printf("send to DLQ: %v", err)
					}
					break
				}
				if err := handle(ctx, msg); err != nil {
					log.Printf("handle message: %v", err)
					continue
				}
			}
			if dlqErr != nil {
				break
			}
			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				log.Printf("commit message: %v", err)
			}
		}
	}
}
