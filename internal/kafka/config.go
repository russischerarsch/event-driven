package kafka

import (
	"os"
	"strings"
)

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

func SetupKafkaConfig() KafkaConfig {
	return KafkaConfig{
		Brokers: strings.Split(os.Getenv("KAFKA_BROKERS"), ","),
		Topic:   os.Getenv("KAFKA_TOPIC"),
		GroupID: os.Getenv("KAFKA_GROUPID"),
	}
}
