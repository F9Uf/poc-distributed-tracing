// Package postgres is the pgx/v5 adapter of consumer.OrderRepository. It uses
// raw SQL and traces every statement with otelpgx; each Save runs in a
// "postgres.Save" span that parents the BEGIN / INSERT / COMMIT spans.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/F9Uf/poc-distributed-tracing/internal/consumer"
	"github.com/F9Uf/poc-distributed-tracing/internal/platform/tracing"
)

const instrumentationName = tracing.ModulePath + "internal/consumer/postgres"

// Repository implements consumer.OrderRepository on a pgx pool.
type Repository struct {
	pool   *pgxpool.Pool
	tracer trace.Tracer
}

var _ consumer.OrderRepository = (*Repository)(nil)

// Open connects to dsn (e.g. postgres://user:pass@host:5432/db) with an
// otelpgx query tracer, and pings the database.
func Open(ctx context.Context, dsn string) (*Repository, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres config: %w", err)
	}
	cfg.ConnConfig.Tracer = &tracer{Tracer: otelpgx.NewTracer(
		// otelpgx follows the current semconv (db.system.name, db.query.text);
		// also set the classic keys that OpenSearch Trace Analytics shows.
		otelpgx.WithTracerAttributes(attribute.String("db.system", "postgresql")),
	)}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	return &Repository{pool: pool, tracer: tracing.Tracer(nil, instrumentationName)}, nil
}

// Close closes the pool.
func (r *Repository) Close() { r.pool.Close() }

const insertOrder = `
INSERT INTO orders (id, customer_id, item_sku, quantity, amount, status, trace_id)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO NOTHING`

const insertEvent = `
INSERT INTO order_events (id, order_id, event_type, payload, trace_id)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO NOTHING`

// Save inserts the order and the event in one transaction. Both inserts are
// first-write-wins: a redelivered event leaves its rows untouched.
func (r *Repository) Save(ctx context.Context, rec consumer.Record) (err error) {
	o, e := rec.Order, rec.Event
	ctx, span := r.tracer.Start(ctx, "postgres.Save", trace.WithAttributes(
		attribute.String("order.id", o.ID), attribute.String("event.id", e.ID),
		attribute.String("db.system", "postgresql")))
	defer func() { tracing.End(span, err) }()
	return classify(pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, insertOrder,
			o.ID, o.CustomerID, o.ItemSKU, o.Quantity, o.Amount, string(o.Status), o.TraceID); err != nil {
			return fmt.Errorf("insert order: %w", err)
		}
		if _, err := tx.Exec(ctx, insertEvent, e.ID, e.OrderID, e.Type, string(e.Payload), e.TraceID); err != nil {
			return fmt.Errorf("insert order event: %w", err)
		}
		return nil
	}))
}

// classify wraps integrity constraint violations (SQLSTATE class 23: check,
// not-null, unique, foreign key) with consumer.ErrRejected: the same row will
// be refused again, so they are not retried. Everything else stays transient.
func classify(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "23") {
		return fmt.Errorf("%w: %w", consumer.ErrRejected, err)
	}
	return err
}

// tracer adds db.statement (the classic semconv key) next to otelpgx's
// db.query.text on every query span.
type tracer struct{ *otelpgx.Tracer }

func (t *tracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = t.Tracer.TraceQueryStart(ctx, conn, data)
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("db.statement", data.SQL))
	return ctx
}
