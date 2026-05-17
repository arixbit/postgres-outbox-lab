package lab

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Counts reports the current row counts in the lab tables.
type Counts struct {
	Orders          int64
	OutboxMessages  int64
	PublishedEvents int64
}

// Reset recreates all isolated outbox lab tables.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	statements := []string{
		`DROP TABLE IF EXISTS outbox_lab_published_events`,
		`DROP TABLE IF EXISTS outbox_lab_messages`,
		`DROP TABLE IF EXISTS outbox_lab_orders`,
		`CREATE TABLE outbox_lab_orders (
    id           BIGSERIAL PRIMARY KEY,
    order_no     TEXT NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    status       TEXT NOT NULL DEFAULT 'created',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
)`,
		`CREATE TABLE outbox_lab_messages (
    id             BIGSERIAL PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id   BIGINT NOT NULL,
    topic          TEXT NOT NULL,
    payload        JSONB NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'sent', 'failed')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    next_run_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by      TEXT,
    locked_at      TIMESTAMPTZ,
    last_error     TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ
)`,
		`CREATE INDEX outbox_lab_messages_ready_idx
ON outbox_lab_messages (status, next_run_at, id)`,
		`CREATE TABLE outbox_lab_published_events (
    id          BIGSERIAL PRIMARY KEY,
    message_id  BIGINT NOT NULL,
    topic       TEXT NOT NULL,
    payload     JSONB NOT NULL,
    publisher   TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
)`,
	}

	for _, stmt := range statements {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("reset schema: %w", err)
		}
	}
	return nil
}

// ReadCounts returns counts from the three lab tables.
func ReadCounts(ctx context.Context, pool *pgxpool.Pool) (Counts, error) {
	var counts Counts
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_lab_orders`).Scan(&counts.Orders); err != nil {
		return counts, fmt.Errorf("count orders: %w", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_lab_messages`).Scan(&counts.OutboxMessages); err != nil {
		return counts, fmt.Errorf("count outbox messages: %w", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_lab_published_events`).Scan(&counts.PublishedEvents); err != nil {
		return counts, fmt.Errorf("count published events: %w", err)
	}
	return counts, nil
}
