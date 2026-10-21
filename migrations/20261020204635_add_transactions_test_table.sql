-- +goose Up
CREATE TABLE transactions_test
(
    id            BIGSERIAL PRIMARY KEY  NOT NULL,
    currency      TransactionCurrency NOT NULL,
    amount        BIGINT              NOT NULL,
    sourceID      BIGINT              NOT NULL,
    destinationID BIGINT              NOT NULL,
    created_at    TIMESTAMPTZ         NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS transactions_test CASCADE;