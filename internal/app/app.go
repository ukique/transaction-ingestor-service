package app

import (
	"context"
	"sync"

	"github.com/ukique/transaction-ingestor-service/internal/config/secrets"
	"github.com/ukique/transaction-ingestor-service/internal/core/database"
	"github.com/ukique/transaction-ingestor-service/internal/features/transaction/consumer"
	"github.com/ukique/transaction-ingestor-service/internal/features/transaction/repository"
	"github.com/ukique/transaction-ingestor-service/internal/kafka"
)

type Config struct {
	AWSSecrets secrets.AWSSecrets
	Ctx        context.Context
}

func Run(cfg Config) error {
	transactionsBroker, err := kafka.NewBroker(cfg.AWSSecrets.KafkaPort, "transactions", "transactions")
	if err != nil {
		return err
	}
	defer transactionsBroker.Close()

	transactionsRetry1MinBroker, err := kafka.NewBroker(cfg.AWSSecrets.KafkaPort, "transactions-retry-1m", "transactions.retry.1m")
	if err != nil {
		return err
	}
	defer transactionsRetry1MinBroker.Close()

	transactionsRetry10MinBroker, err := kafka.NewBroker(cfg.AWSSecrets.KafkaPort, "transactions-retry-10m", "transactions.retry.10m")
	if err != nil {
		return err
	}
	defer transactionsRetry10MinBroker.Close()

	transactionsDLQBroker, err := kafka.NewBroker(cfg.AWSSecrets.KafkaPort, "transactions-dlq", "transactions.dlq")
	if err != nil {
		return err
	}
	defer transactionsDLQBroker.Close()

	pool, err := database.CreateConnection(cfg.Ctx, cfg.AWSSecrets.DataBaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	transactionRepo := repository.NewTransactionRepo(pool)
	transactionConsumer := consumer.NewTransactionConsumer(transactionRepo, transactionsBroker, transactionsRetry1MinBroker, transactionsRetry10MinBroker, transactionsDLQBroker)

	var wg sync.WaitGroup
	// Consumers
	wg.Go(func() {
		transactionConsumer.TransactionConsumer(cfg.Ctx)
	})
	wg.Go(func() {
		transactionConsumer.Retry1MinuteConsumer(cfg.Ctx)
	})
	wg.Go(func() {
		transactionConsumer.Retry10MinuteConsumer(cfg.Ctx)
	})
	wg.Go(func() {
		transactionConsumer.DLQConsumer(cfg.Ctx)
	})
	wg.Wait()

	return nil
}
