package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Produce queues a record for async sending and returns immediately.
// In tests, call b.Cl.Flush(ctx) afterwards to wait until all
// buffered records are written to Kafka.
func (b *Broker) Produce(ctx context.Context, record *kgo.Record) {
	b.Cl.Produce(ctx, record, func(record *kgo.Record, err error) {
		if err != nil {
			fmt.Printf("record had a produce error: %v\n", err)
		}
	})
}
