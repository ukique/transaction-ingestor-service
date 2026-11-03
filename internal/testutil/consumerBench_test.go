package main_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/ukique/transaction-ingestor-service/internal/config"
	"github.com/ukique/transaction-ingestor-service/internal/core/database"
	"github.com/ukique/transaction-ingestor-service/internal/features/transaction/consumer"
	"github.com/ukique/transaction-ingestor-service/internal/kafka"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

type countingRepo struct {
	pool   *pgxpool.Pool
	target int64
	saved  atomic.Int64
	done   chan struct{}
	once   sync.Once
}

func newCountingRepo(pool *pgxpool.Pool, target int) *countingRepo {
	return &countingRepo{
		pool:   pool,
		target: int64(target),
		done:   make(chan struct{}),
	}
}

func (r *countingRepo) SaveTransaction(ctx context.Context, t models.Transaction) error {
	if err := saveTransaction(ctx, r.pool, t); err != nil {
		return err
	}
	if r.saved.Add(1) >= r.target {
		r.once.Do(func() { close(r.done) })
	}
	return nil
}

// BenchmarkTransactionConsumer measures Kafka consumption, JSON decoding, and Postgres inserts.
//
// Run with a fixed count because each iteration produces and consumes b.N messages:
//
//	go test -bench=BenchmarkTransactionConsumer -benchtime=2000x -benchmem -run='^$' ./internal/testutil
func BenchmarkTransactionConsumer(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conf, err := config.LoadConfig(ctx)
	if err != nil {
		b.Fatalf("failed to load config: %v", err)
	}

	kafkaAddr := "localhost:" + conf.AWSSecrets.KafkaPort

	pool, err := database.CreateConnection(ctx, conf.AWSSecrets.DataBaseURL)
	if err != nil {
		b.Fatalf("failed to connect to postgres: %v", err)
	}
	b.Cleanup(pool.Close)

	if err := truncateTransactionTable(ctx, pool); err != nil {
		b.Fatalf("failed to truncate before run: %v", err)
	}
	b.Cleanup(func() {
		if err := truncateTransactionTable(context.Background(), pool); err != nil {
			b.Errorf("failed to truncate after run: %v", err)
		}
	})

	topic := fmt.Sprintf("transactions_test_%d", time.Now().UnixNano())

	cl, err := kgo.NewClient(kgo.SeedBrokers(kafkaAddr))
	if err != nil {
		b.Fatalf("failed to create producer: %v", err)
	}
	b.Cleanup(cl.Close)

	kCtx, kCancel := context.WithTimeout(ctx, 15*time.Second)
	defer kCancel()

	adm := kadm.NewClient(cl)
	created, err := adm.CreateTopics(kCtx, 1, 1, nil, topic)
	if err != nil {
		b.Fatalf("failed to create topic: %v", err)
	}
	for _, r := range created {
		if r.Err != nil {
			b.Fatalf("failed to create topic %s: %v", r.Topic, r.Err)
		}
	}
	b.Cleanup(func() {
		dCtx, dCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dCancel()
		if _, err := adm.DeleteTopics(dCtx, topic); err != nil {
			b.Errorf("failed to delete topic %s: %v", topic, err)
		}
	})

	records := make([]*kgo.Record, b.N)
	for i := range records {
		r, err := GenerateRecord(int64(i), conf.IntegrationTest)
		if err != nil {
			b.Fatalf("failed to GenerateRecord: %v", err)
		}
		r.Topic = topic
		records[i] = r
	}
	if err := cl.ProduceSync(kCtx, records...).FirstErr(); err != nil {
		b.Fatalf("failed to produce records: %v", err)
	}

	broker, err := kafka.NewBroker(conf.AWSSecrets.KafkaPort, topic+"-group", topic)
	if err != nil {
		b.Fatalf("failed to create broker: %v", err)
	}
	b.Cleanup(broker.Close)

	repo := newCountingRepo(pool, b.N)
	c := consumer.NewTransactionConsumer(repo, broker, broker, broker, broker)
	finished := make(chan struct{})

	b.ReportAllocs()
	b.ResetTimer()

	go func() {
		defer close(finished)
		c.TransactionConsumer(ctx)
	}()

	select {
	case <-repo.done:
		b.StopTimer()
	case <-time.After(2 * time.Minute):
		b.StopTimer()
		cancel()
		b.Fatalf("timeout: saved %d of %d records", repo.saved.Load(), b.N)
	}

	cancel()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		b.Error("consumer did not stop after context cancel")
	}

	// Counting RPS
	elapsed := b.Elapsed().Seconds()
	rps := float64(repo.saved.Load()) / elapsed
	b.ReportMetric(rps, "records/s")
}
