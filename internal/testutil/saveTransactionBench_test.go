package main_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ukique/transaction-ingestor-service/internal/config"
	"github.com/ukique/transaction-ingestor-service/internal/core/database"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

func saveTransaction(ctx context.Context, pool *pgxpool.Pool, t models.Transaction) error {
	const query = `
	INSERT INTO transactions_test(currency, amount, sourceID, destinationID, created_at)
	VALUES ($1,$2,$3,$4,$5);`
	_, err := pool.Exec(ctx, query, t.Currency, t.Amount, t.SourceID, t.DestinationID, t.CreatedAt)
	return err
}

func truncateTransactionTable(ctx context.Context, pool *pgxpool.Pool) error {
	const query = `
	TRUNCATE TABLE transactions_test RESTART IDENTITY;
`
	_, err := pool.Exec(ctx, query)
	if err != nil {
		return err
	}
	return nil
}

func BenchmarkSaveTransaction(b *testing.B) {
	ctx := context.Background()

	conf, err := config.LoadConfig(ctx)
	if err != nil {
		b.Fatalf("failed to load config: %v", err)
	}

	pool, err := database.CreateConnection(ctx, conf.AWSSecrets.DataBaseURL)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)

	// Registered right after the pool, so it runs even if setup fails below.
	// Cleanups run in LIFO order, so this runs before pool.Close.
	b.Cleanup(func() {
		if err := truncateTransactionTable(ctx, pool); err != nil {
			slog.Error("failed to truncateTransactionTable", "err", err)
		}
	})

	// Start from a clean table in case a previous run crashed.
	if err := truncateTransactionTable(ctx, pool); err != nil {
		b.Fatalf("failed to truncate before run: %v", err)
	}

	records := make([]models.Transaction, b.N)
	for i := range records {
		r, err := GenerateRecord(int64(i), conf.IntegrationTest)
		if err != nil {
			b.Fatalf("failed to GenerateRecord: %v", err)
		}
		if err := json.Unmarshal(r.Value, &records[i]); err != nil {
			b.Fatalf("failed to decode record: %v", err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		if err := saveTransaction(ctx, pool, records[i]); err != nil {
			b.Fatal(err)
		}
	}
}
