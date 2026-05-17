package outbox

import (
	"context"
	"time"
)

// Message is one outbox record ready to be delivered.
type Message struct {
	ID          int64
	Topic       string
	Payload     string
	Attempts    int
	CreatedAt   time.Time
	AggregateID int64
}

// Publisher is the boundary between PostgreSQL outbox and an external broker.
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
}
