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
	handleSleep  = 1 * time.Second
)

func (c *Consumer) Run(ctx context.Context) (kafka.Message, error) {

	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		log.Printf("fetch message: %v", err)
		return kafka.Message{}, err
	}

	return msg, nil
}

func (c *Consumer) Commit(ctx context.Context, msg kafka.Message) error {
	return c.reader.CommitMessages(ctx)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
