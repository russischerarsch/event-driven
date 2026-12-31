package kafka

import "os"

type KafkaConfig struct {
	Broker  string
	Topic   string
	GroupID string
}

func SetupKafkaConfig() KafkaConfig {
	return KafkaConfig{
		Broker:  os.Getenv("KAFKA_BROKERS"),
		Topic:   os.Getenv("KAFKA_TOPIC"),
		GroupID: os.Getenv("KAFKA_GROUPID"),
	}
}
