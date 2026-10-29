package kafka

import (
	"context"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"
)

func (b *Broker) Consume(ctx context.Context, handler func(record *kgo.Record) error) {
	for {
		fetches := b.Cl.PollFetches(ctx)

		if ctx.Err() != nil {
			return
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			log.Printf("failed to PollFetcher, %v:", errs)
			continue
		}

		fetches.EachRecord(func(r *kgo.Record) {
			if err := handler(r); err != nil {
				log.Printf("failed: %v", err)
				return
			}

			if err := b.Cl.CommitRecords(ctx, r); err != nil {
				log.Printf("failed to CommitRecords %d: %v", r.Offset, err)
			}
		})
	}
}
