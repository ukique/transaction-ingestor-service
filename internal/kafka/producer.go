package kafka

import (
	"context"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Produce queues a record for async sending and returns immediately.
// In testutil, call b.Cl.Flush(ctx) afterwards to wait until all
// buffered records are written to Kafka.
func (b *Broker) Produce(ctx context.Context, record *kgo.Record) {
	b.Cl.Produce(ctx, record, func(record *kgo.Record, err error) {
		if err != nil {
			slog.Error("produce failed", "error", err)
		}
	})
}
