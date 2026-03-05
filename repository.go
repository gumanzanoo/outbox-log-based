package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

var ErrOrderNotFound = errors.New("order not found")

type Repository struct {
	db *sql.DB
}

func mustOpenRepository(ctx context.Context, dsn string) *Repository {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		log.Fatalf("error parsing DSN: %v", err)
	}

	db := stdlib.OpenDB(*config)

	deadline := time.Now().Add(30 * time.Second)
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := db.PingContext(pingCtx)
		cancel()
		if err == nil {
			return &Repository{db: db}
		}
		if time.Now().After(deadline) {
			log.Fatalf("error connecting to DB: %v", err)
		}
		time.Sleep(1 * time.Second)
	}
}

func (r *Repository) Close() {
	_ = r.db.Close()
}

func (r *Repository) CreateOrderWithOutbox(ctx context.Context, orderID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	if err := r.insertOrderTx(ctx, tx, orderID); err != nil {
		_ = tx.Rollback()
		return err
	}

	if err := r.insertOutboxTx(ctx, tx, orderID); err != nil {
		_ = tx.Rollback()
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

func (r *Repository) insertOrderTx(ctx context.Context, tx *sql.Tx, orderID string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO orders (id, status) VALUES ($1, $2)`, orderID, "PENDING")
	return err
}

func (r *Repository) insertOutboxTx(ctx context.Context, tx *sql.Tx, orderID string) error {
	payload := map[string]any{"order_id": orderID}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO outbox (id, aggregate_id, aggregate_type, type, payload)
		VALUES ($1, $2, $3, $4, $5)
	`, uuid.New(), orderID, "order", "order.created", payloadJSON)
	return err
}

func (r *Repository) GetOrderStatus(ctx context.Context, orderID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var status string
	err := r.db.QueryRowContext(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrOrderNotFound
	}
	return status, err
}

func (r *Repository) CreatePaymentSuccess(ctx context.Context, orderID string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := r.db.ExecContext(ctx, `
		INSERT INTO payments (id, order_id, status)
		VALUES ($1, $2, $3)
	`, uuid.New(), orderID, "SUCCESS")
	return err
}
