package main_test

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/ukique/transaction-ingestor-service/internal/config"
	"github.com/ukique/transaction-ingestor-service/internal/kafka"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

func GetRandomCurrency() models.TransactionCurrency {
	types := []models.TransactionCurrency{models.CurrencyEUR, models.CurrencyGBP, models.CurrencyJPY, models.CurrencyUSD}
	randIndex := rand.IntN(len(types))
	return types[randIndex]
}

func randRange(min, max int64) int64 {
	return rand.Int64N(max-min+1) + min
}

func GenerateRecord(transactionID int64, t config.IntegrationTestConfig) (*kgo.Record, error) {
	transactionBody := models.Transaction{
		ID:            transactionID,
		Currency:      GetRandomCurrency(),
		Amount:        randRange(t.TestAmountMin, t.TestAmountMax),
		SourceID:      randRange(t.TestSourceIDMin, t.TestSourceIDMax),
		DestinationID: randRange(t.TestDestinationIDMin, t.TestDestinationIDMax),
		CreatedAt:     time.Now(),
	}
	transaction, err := json.Marshal(transactionBody)
	if err != nil {
		return nil, err
	}
	record := &kgo.Record{
		Key:   []byte(transactionBody.Currency),
		Value: transaction,
		Topic: "transactions",
	}

	return record, nil
}

// TestIntegration produces test messages to Kafka for the
// transaction-ingestor service. It exists only for local development
// and integration tests. Never use it once the service is connected to
// the production data source.
func TestIntegration(t *testing.T) {
	ctx := context.Background()
	conf, err := config.LoadConfig(ctx)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	b, err := kafka.NewBroker(conf.AWSSecrets.KafkaPort, "transactions")
	if err != nil {
		t.Fatalf("failed to create broker: %v", err)
	}
	t.Cleanup(func() {
		b.Close()
	})

	for i := range conf.IntegrationTest.TestTransactionCount {
		record, err := GenerateRecord(i+1, conf.IntegrationTest)
		if err != nil {
			t.Fatalf("failed to generate record: %v", err)
		}

		b.Produce(t.Context(), record)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	if err = b.Cl.Flush(ctx); err != nil {
		t.Fatalf("failed to flush %v:", err)
	}
}
