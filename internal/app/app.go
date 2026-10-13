package app

import "github.com/ukique/transaction-ingestor-service/internal/kafka"

type Config struct {
	KafkaPort string
}

func Run(cfg Config) error {
	_, err := kafka.NewBroker(cfg.KafkaPort)
	if err != nil {
		return err
	}
	return nil
}
