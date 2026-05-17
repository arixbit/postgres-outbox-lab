package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store coordinates business writes and outbox message state.
type Store struct {
	pool    *pgxpool.Pool
	relayID string
}

// CreateOrderInput is the business input for the lab order use case.
type CreateOrderInput struct {
	OrderNo     string
	AmountCents int64
}

// CreateOrderResult contains the business row and outbox message IDs.
type CreateOrderResult struct {
	OrderID   int64
	MessageID int64
}

// NewStore creates a Store bound to one relay identity.
func NewStore(pool *pgxpool.Pool, relayID string) *Store {
	if relayID == "" {
		relayID = "relay-1"
	}
	return &Store{pool: pool, relayID: relayID}
}

// CreateOrder writes an order and its outbox message in the same transaction.
func (s *Store) CreateOrder(ctx context.Context, in CreateOrderInput) (CreateOrderResult, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return CreateOrderResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var orderID int64
	if err := tx.QueryRow(ctx, `
INSERT INTO outbox_lab_orders (order_no, amount_cents)
VALUES ($1, $2)
RETURNING id
`, in.OrderNo, in.AmountCents).Scan(&orderID); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert order: %w", err)
	}

	payload, err := json.Marshal(map[string]any{
		"event_id":     fmt.Sprintf("order-%d-created", orderID),
		"order_id":     orderID,
		"order_no":     in.OrderNo,
		"amount_cents": in.AmountCents,
	})
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("marshal payload: %w", err)
	}

	var messageID int64
	if err := tx.QueryRow(ctx, `
INSERT INTO outbox_lab_messages (
    aggregate_type,
    aggregate_id,
    topic,
    payload,
    status
)
VALUES ('order', $1, 'order.created', $2::jsonb, 'pending')
RETURNING id
`, orderID, string(payload)).Scan(&messageID); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert outbox message: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return CreateOrderResult{}, err
	}

	return CreateOrderResult{OrderID: orderID, MessageID: messageID}, nil
}

// RecoverProcessing moves processing messages back to pending for this lab.
func (s *Store) RecoverProcessing(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
UPDATE outbox_lab_messages
SET status = 'pending',
    locked_by = NULL,
    locked_at = NULL,
    next_run_at = now()
WHERE status = 'processing'
`)
	if err != nil {
		return 0, fmt.Errorf("recover processing messages: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (s *Store) markSent(ctx context.Context, messageID int64) error {
	_, err := s.pool.Exec(ctx, `
UPDATE outbox_lab_messages
SET status = 'sent',
    sent_at = now(),
    locked_by = NULL,
    locked_at = NULL,
    last_error = NULL
WHERE id = $1
`, messageID)
	if err != nil {
		return fmt.Errorf("mark sent: %w", err)
	}
	return nil
}

func (s *Store) markFailed(ctx context.Context, messageID int64, publishErr error) error {
	nextRunAt := time.Now().Add(2 * time.Second)
	_, err := s.pool.Exec(ctx, `
UPDATE outbox_lab_messages
SET status = 'failed',
    next_run_at = $2,
    locked_by = NULL,
    locked_at = NULL,
    last_error = $3
WHERE id = $1
`, messageID, nextRunAt, publishErr.Error())
	if err != nil {
		return fmt.Errorf("mark failed: %w", err)
	}
	return nil
}
