package kafka

import (
	"os"
)

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

func SetupKafkaConfig() KafkaConfig {
	return KafkaConfig{
		Brokers: []string{os.Getenv("KAFKA_BROKERS")},
		Topic:   os.Getenv("KAFKA_TOPIC"),
		GroupID: os.Getenv("KAFKA_GROUPID"),
	}
}
