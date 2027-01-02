package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type DLQProducer struct {
	writer *kafka.Writer
}

func NewDLQProducer(cfg KafkaConfig) *DLQProducer {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Topic:        cfg.DLQTopic,
		Async:        false,
		Balancer:     &kafka.Hash{},
		Brokers:      cfg.Brokers,
		RequiredAcks: int(kafka.RequireOne),
	})
	writer.AllowAutoTopicCreation = true
	return &DLQProducer{
		writer: writer,
	}
}

func (p *DLQProducer) Send(ctx context.Context, key, value []byte) error {

	err := p.writer.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
	if err != nil {
		return err
	}
	return nil
}

func (p *DLQProducer) Close() error {
	return p.writer.Close()
}
