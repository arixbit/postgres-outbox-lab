package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/arixbit/postgres-outbox-lab/internal/db"
	"github.com/arixbit/postgres-outbox-lab/internal/lab"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := db.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := lab.Reset(ctx, pool); err != nil {
		log.Fatal(err)
	}
	counts, err := lab.ReadCounts(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("ready orders=%d outbox_messages=%d published_events=%d\n", counts.Orders, counts.OutboxMessages, counts.PublishedEvents)
}
