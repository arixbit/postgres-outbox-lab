package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// RelayResult summarizes one relay batch.
type RelayResult struct {
	Claimed        int
	Published      int
	MarkedSent     int
	Failed         int
	SimulatedCrash bool
}

// RelayOnce claims a batch with SKIP LOCKED, publishes it, then marks sent.
func (s *Store) RelayOnce(ctx context.Context, publisher Publisher, limit int, simulateCrashAfterPublish bool) (RelayResult, error) {
	if limit <= 0 {
		limit = 10
	}

	messages, err := s.claim(ctx, limit)
	if err != nil {
		return RelayResult{}, err
	}

	result := RelayResult{Claimed: len(messages)}
	for _, msg := range messages {
		if err := publisher.Publish(ctx, msg); err != nil {
			result.Failed++
			if markErr := s.markFailed(ctx, msg.ID, err); markErr != nil {
				return result, markErr
			}
			continue
		}

		result.Published++
		if simulateCrashAfterPublish {
			result.SimulatedCrash = true
			return result, nil
		}

		if err := s.markSent(ctx, msg.ID); err != nil {
			return result, err
		}
		result.MarkedSent++
	}

	return result, nil
}

func (s *Store) claim(ctx context.Context, limit int) ([]Message, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
SELECT id, aggregate_id, topic, payload::text, attempts, created_at
FROM outbox_lab_messages
WHERE status IN ('pending', 'failed')
  AND next_run_at <= now()
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED
`, limit)
	if err != nil {
		return nil, fmt.Errorf("select outbox messages: %w", err)
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		if err := rows.Scan(&msg.ID, &msg.AggregateID, &msg.Topic, &msg.Payload, &msg.Attempts, &msg.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan outbox message: %w", err)
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox messages: %w", err)
	}

	for _, msg := range messages {
		if _, err := tx.Exec(ctx, `
UPDATE outbox_lab_messages
SET status = 'processing',
    attempts = attempts + 1,
    locked_by = $2,
    locked_at = now()
WHERE id = $1
`, msg.ID, s.relayID); err != nil {
			return nil, fmt.Errorf("claim outbox message %d: %w", msg.ID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return messages, nil
}
