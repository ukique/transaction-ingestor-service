package app

import (
	"context"

	"github.com/ukique/transaction-ingestor-service/internal/core/database"
	"github.com/ukique/transaction-ingestor-service/internal/features/transaction/consumer"
	"github.com/ukique/transaction-ingestor-service/internal/features/transaction/repository"
	"github.com/ukique/transaction-ingestor-service/internal/kafka"
)

type Config struct {
	KafkaPort   string
	PostgresURL string
	Ctx         context.Context
}

func Run(cfg Config) error {
	broker, err := kafka.NewBroker(cfg.KafkaPort, "transactions")
	if err != nil {
		return err
	}

	pool, err := database.CreateConnection(cfg.Ctx, cfg.PostgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	transactionRepo := repository.NewTransactionRepo(pool)
	transactionConsumer := consumer.NewTransactionConsumer(transactionRepo, broker)

	// Consumers
	transactionConsumer.TransactionConsumer(cfg.Ctx)
	return nil
}
