package consumer

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

type TransactionRepo interface {
	SaveTransaction(ctx context.Context, t models.Transaction) error
}
type Consumer interface {
	Consume(ctx context.Context, handler func(record *kgo.Record) error)
}
type TransactionConsumer struct {
	transactionRepo TransactionRepo
	consumer        Consumer
}

func NewTransactionConsumer(transactionRepo TransactionRepo, consumer Consumer) *TransactionConsumer {
	return &TransactionConsumer{
		transactionRepo: transactionRepo,
		consumer:        consumer,
	}
}

func (c TransactionConsumer) TransactionConsumer(ctx context.Context) {
	c.consumer.Consume(ctx, func(record *kgo.Record) error {
		var transaction models.Transaction
		if err := json.Unmarshal(record.Value, &transaction); err != nil {
			slog.Error("failed to Unmarshal transaction: ", "error", err)
			return err
		}
		if err := c.transactionRepo.SaveTransaction(ctx, transaction); err != nil {
			slog.Error("failed to SaveTransaction", "error", err)
			return err
		}
		return nil
	})
}
