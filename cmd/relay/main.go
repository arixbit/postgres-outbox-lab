package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/arixbit/postgres-outbox-lab/internal/db"
	"github.com/arixbit/postgres-outbox-lab/internal/lab"
	"github.com/arixbit/postgres-outbox-lab/internal/outbox"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := lab.Reset(ctx, pool); err != nil {
		log.Fatal(err)
	}

	store := outbox.NewStore(pool, "relay-demo")
	for i := 1; i <= 3; i++ {
		if _, err := store.CreateOrder(ctx, outbox.CreateOrderInput{
			OrderNo:     fmt.Sprintf("ORD-%03d", i),
			AmountCents: int64(i) * 1000,
		}); err != nil {
			log.Fatal(err)
		}
	}

	publisher := outbox.NewDBPublisher(pool, "db-publisher")
	result, err := store.RelayOnce(ctx, publisher, 10, false)
	if err != nil {
		log.Fatal(err)
	}
	counts, err := lab.ReadCounts(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("claimed=%d published=%d marked_sent=%d failed=%d\n", result.Claimed, result.Published, result.MarkedSent, result.Failed)
	fmt.Printf("orders=%d outbox_messages=%d published_events=%d\n", counts.Orders, counts.OutboxMessages, counts.PublishedEvents)
}
