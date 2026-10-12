-- +goose Up
CREATE TYPE TransactionCurrency as ENUM(
    'JPY',
    'USD',
    'GBP',
    'EUR'
);

CREATE TABLE transactions
(
    id            BIGINT PRIMARY KEY  NOT NULL,
    currency      TransactionCurrency NOT NULL,
    amount        BIGINT              NOT NULL,
    sourceID      BIGINT              NOT NULL,
    destinationID BIGINT              NOT NULL,
    created_at    TIMESTAMPTZ         NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS transactions CASCADE;
DROP TYPE IF EXISTS transactionCurrency;
