package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/ukique/transaction-ingestor-service/internal/kafka"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

type TransactionRepo interface {
	SaveTransaction(ctx context.Context, t models.Transaction) error
}

type TransactionConsumer struct {
	transactionRepo  TransactionRepo
	broker           *kafka.Broker
	retry1MinBroker  *kafka.Broker
	retry10MinBroker *kafka.Broker
	dlqBroker        *kafka.Broker
}

func NewTransactionConsumer(
	transactionRepo TransactionRepo,
	transactionsBroker *kafka.Broker,
	transactionsRetry1MinBroker *kafka.Broker,
	transactionsRetry10MinBroker *kafka.Broker,
	transactionsDLQBroker *kafka.Broker,
) *TransactionConsumer {
	return &TransactionConsumer{
		transactionRepo:  transactionRepo,
		broker:           transactionsBroker,
		retry1MinBroker:  transactionsRetry1MinBroker,
		retry10MinBroker: transactionsRetry10MinBroker,
		dlqBroker:        transactionsDLQBroker,
	}
}

type Action int

const (
	Retry Action = iota
	DLQ
)

func classifySaveTransactionError(err error) Action {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case pgerrcode.UniqueViolation,
			pgerrcode.ForeignKeyViolation,
			pgerrcode.NotNullViolation,
			pgerrcode.CheckViolation:
			return DLQ
		default:
			return Retry
		}
	}
	return Retry
}

// publish sends a NEW record to topic using the given broker's client.
// The original record is not modified, so Consume can safely commit it afterwards.
// It returns nil only if the record was written successfully.
func (c *TransactionConsumer) publish(
	ctx context.Context,
	broker *kafka.Broker,
	record *kgo.Record,
	err error,
	topic string,
) error {
	out := &kgo.Record{
		Topic: topic,
		Key:   record.Key,
		Value: record.Value,
		Headers: append(slices.Clone(record.Headers), kgo.RecordHeader{
			Key:   "error",
			Value: []byte(err.Error()),
		}),
	}

	if produceErr := broker.Cl.ProduceSync(ctx, out).FirstErr(); produceErr != nil {
		return fmt.Errorf("publish to %s: %w (original error: %v)", topic, produceErr, err)
	}
	return nil
}

func (c *TransactionConsumer) TransactionConsumer(ctx context.Context) {
	c.broker.Consume(ctx, func(record *kgo.Record) error {
		var transaction models.Transaction
		if err := json.Unmarshal(record.Value, &transaction); err != nil {
			return c.publish(ctx, c.broker, record, err, "transactions.dlq")
		}

		if err := c.transactionRepo.SaveTransaction(ctx, transaction); err != nil {
			switch classifySaveTransactionError(err) {
			case Retry:
				return c.publish(ctx, c.broker, record, err, "transactions.retry.1m")
			case DLQ:
				return c.publish(ctx, c.broker, record, err, "transactions.dlq")
			}
		}

		return nil
	})
}

// waitForRetry waits until the retry interval has elapsed since Kafka stored the
// retry. This lets a consumer resume an interrupted wait after restart
// without applying the full delay again.
func waitForRetry(ctx context.Context, recordTimestamp time.Time, retryInterval time.Duration) error {
	remaining := recordTimestamp.Add(retryInterval).Sub(time.Now())
	if remaining <= 0 {
		return nil
	}

	timer := time.NewTimer(remaining)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *TransactionConsumer) Retry1MinuteConsumer(ctx context.Context) {
	c.retry1MinBroker.Consume(ctx, func(record *kgo.Record) error {
		if err := waitForRetry(ctx, record.Timestamp, time.Minute); err != nil {
			return err
		}

		var transaction models.Transaction
		if err := json.Unmarshal(record.Value, &transaction); err != nil {
			return c.publish(ctx, c.retry1MinBroker, record, err, "transactions.dlq")
		}

		if err := c.transactionRepo.SaveTransaction(ctx, transaction); err != nil {
			switch classifySaveTransactionError(err) {
			case Retry:
				return c.publish(ctx, c.retry1MinBroker, record, err, "transactions.retry.10m")
			case DLQ:
				return c.publish(ctx, c.retry1MinBroker, record, err, "transactions.dlq")
			}
		}

		return nil
	})
}

func (c *TransactionConsumer) Retry10MinuteConsumer(ctx context.Context) {
	c.retry10MinBroker.Consume(ctx, func(record *kgo.Record) error {
		if err := waitForRetry(ctx, record.Timestamp, 10*time.Minute); err != nil {
			return err
		}

		var transaction models.Transaction
		if err := json.Unmarshal(record.Value, &transaction); err != nil {
			return c.publish(ctx, c.retry10MinBroker, record, err, "transactions.dlq")
		}

		if err := c.transactionRepo.SaveTransaction(ctx, transaction); err != nil {
			return c.publish(ctx, c.retry10MinBroker, record, err, "transactions.dlq")
		}

		return nil
	})
}

var ErrMessageInDLQ = errors.New("transaction is in DLQ")

// DLQConsumer consumes messages from transactions.dlq topic.
// It logs every error stored in the record headers (one per stage the message passed through).
// It returns ErrMessageInDLQ, therefore the offset for this topic will not be committed.
func (c *TransactionConsumer) DLQConsumer(ctx context.Context) {
	c.dlqBroker.Consume(ctx, func(record *kgo.Record) error {
		var errs []string
		for _, h := range record.Headers {
			if h.Key == "error" {
				errs = append(errs, string(h.Value))
			}
		}

		lastErr := ""
		if len(errs) > 0 {
			lastErr = errs[len(errs)-1]
		}

		slog.Error(
			"transaction sent to DLQ",
			"error", lastErr, // the latest (final) error
			"error_history", errs, // all errors, from the first stage to the last
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
		)

		return ErrMessageInDLQ
	})
}
