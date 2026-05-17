package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DBPublisher records published events in PostgreSQL to make the lab observable.
type DBPublisher struct {
	pool *pgxpool.Pool
	name string
}

// NewDBPublisher creates a Publisher that writes to outbox_lab_published_events.
func NewDBPublisher(pool *pgxpool.Pool, name string) *DBPublisher {
	if name == "" {
		name = "db-publisher"
	}
	return &DBPublisher{pool: pool, name: name}
}

// Publish records one published event.
func (p *DBPublisher) Publish(ctx context.Context, msg Message) error {
	_, err := p.pool.Exec(ctx, `
INSERT INTO outbox_lab_published_events (message_id, topic, payload, publisher)
VALUES ($1, $2, $3::jsonb, $4)
`, msg.ID, msg.Topic, msg.Payload, p.name)
	if err != nil {
		return fmt.Errorf("publish message %d: %w", msg.ID, err)
	}
	return nil
}

// CountByMessage returns how many times one message has been published.
func (p *DBPublisher) CountByMessage(ctx context.Context, messageID int64) (int64, error) {
	var count int64
	if err := p.pool.QueryRow(ctx, `
SELECT COUNT(*) FROM outbox_lab_published_events WHERE message_id = $1
`, messageID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count published events: %w", err)
	}
	return count, nil
}
