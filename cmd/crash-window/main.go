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

	store := outbox.NewStore(pool, "relay-crash-window")
	created, err := store.CreateOrder(ctx, outbox.CreateOrderInput{
		OrderNo:     "ORD-CRASH-001",
		AmountCents: 9900,
	})
	if err != nil {
		log.Fatal(err)
	}

	publisher := outbox.NewDBPublisher(pool, "db-publisher")
	first, err := store.RelayOnce(ctx, publisher, 1, true)
	if err != nil {
		log.Fatal(err)
	}
	afterCrash, err := publisher.CountByMessage(ctx, created.MessageID)
	if err != nil {
		log.Fatal(err)
	}

	recovered, err := store.RecoverProcessing(ctx)
	if err != nil {
		log.Fatal(err)
	}
	second, err := store.RelayOnce(ctx, publisher, 1, false)
	if err != nil {
		log.Fatal(err)
	}
	afterRetry, err := publisher.CountByMessage(ctx, created.MessageID)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("message_id=%d\n", created.MessageID)
	fmt.Printf("first_relay claimed=%d published=%d marked_sent=%d simulated_crash=%v\n", first.Claimed, first.Published, first.MarkedSent, first.SimulatedCrash)
	fmt.Printf("published_after_crash=%d recovered_processing=%d\n", afterCrash, recovered)
	fmt.Printf("second_relay claimed=%d published=%d marked_sent=%d\n", second.Claimed, second.Published, second.MarkedSent)
	fmt.Printf("published_after_retry=%d\n", afterRetry)
}
