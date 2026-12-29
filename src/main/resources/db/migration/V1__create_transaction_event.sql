CREATE TABLE transaction_event (
    event_id TEXT PRIMARY KEY,
    event_timestamp TIMESTAMPTZ NOT NULL,
    currency_code VARCHAR(3) NOT NULL,
    amount NUMERIC NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT transaction_event_amount_positive CHECK (amount > 0),
    CONSTRAINT transaction_event_currency_uppercase_iso_shape CHECK (currency_code ~ '^[A-Z]{3}$')
);

CREATE INDEX transaction_event_event_timestamp_idx
    ON transaction_event (event_timestamp);
