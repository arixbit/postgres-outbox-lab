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

	store := outbox.NewStore(pool, "relay-create-order")
	result, err := store.CreateOrder(ctx, outbox.CreateOrderInput{
		OrderNo:     fmt.Sprintf("ORD-%d", time.Now().UnixNano()),
		AmountCents: 9900,
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("order_id=%d outbox_message_id=%d\n", result.OrderID, result.MessageID)
}
