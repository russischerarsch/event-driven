package kafka

import (
	"context"
	"os"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer() *Producer {
	return &Producer{
		writer: kafka.NewWriter(kafka.WriterConfig{
			Topic:        os.Getenv("KAFKA_TOPIC"),
			Async:        false,
			Balancer:     &kafka.Hash{},
			Brokers:      []string{os.Getenv("KAFKA_BROKERS")},
			RequiredAcks: 1,
		}),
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
