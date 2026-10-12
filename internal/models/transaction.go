package models

import "time"

type Transaction struct {
	ID            int64               `json:"transaction_id"`
	Currency      TransactionCurrency `json:"currency"`
	Amount        int64               `json:"amount"` // amount in the smallest currency unit
	SourceID      int64               `json:"source_id"`
	DestinationID int64               `json:"destination_id"`
	CreatedAt     time.Time           `json:"created_at"`
}

type TransactionCurrency string

const (
	CurrencyJPY TransactionCurrency = "JPY"
	CurrencyUSD TransactionCurrency = "USD"
	CurrencyGBP TransactionCurrency = "GBP"
	CurrencyEUR TransactionCurrency = "EUR"
)
