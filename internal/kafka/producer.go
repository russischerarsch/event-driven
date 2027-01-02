package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(cfg KafkaConfig) *Producer {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Topic:        cfg.Topic,
		Async:        false,
		Balancer:     &kafka.Hash{},
		Brokers:      cfg.Brokers,
		RequiredAcks: int(kafka.RequireOne),
	})
	writer.AllowAutoTopicCreation = true
	return &Producer{
		writer: writer,
	}
}

func (p *Producer) Send(ctx context.Context, key, value []byte) error {

	err := p.writer.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
	if err != nil {
		return err
	}
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
