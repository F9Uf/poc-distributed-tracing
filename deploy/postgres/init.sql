-- Schema for order-consumer. Runs once, when the Postgres volume is empty.

CREATE TABLE orders (
    id          UUID PRIMARY KEY,
    customer_id TEXT          NOT NULL,
    item_sku    TEXT          NOT NULL,
    quantity    INTEGER       NOT NULL,
    amount      NUMERIC(12,2) NOT NULL,
    status      TEXT          NOT NULL CHECK (status IN ('CONFIRMED', 'FAILED')),
    trace_id    TEXT,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    -- Demo poison message: the consumer can never persist this customer, so
    -- the event fails with a non-retryable constraint violation.
    CONSTRAINT orders_customer_not_poison CHECK (customer_id <> 'cust-poison')
);

CREATE TABLE order_events (
    id         UUID PRIMARY KEY,
    order_id   UUID        NOT NULL REFERENCES orders (id),
    event_type TEXT        NOT NULL,
    payload    JSONB       NOT NULL,
    trace_id   TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX order_events_order_id_idx ON order_events (order_id);
CREATE INDEX orders_trace_id_idx ON orders (trace_id);
CREATE INDEX order_events_trace_id_idx ON order_events (trace_id);
