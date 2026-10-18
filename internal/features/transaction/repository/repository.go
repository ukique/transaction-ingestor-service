package repository

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ukique/transaction-ingestor-service/internal/models"
)

type TransactionRepo struct {
	pool *pgxpool.Pool
}

func NewTransactionRepo(pool *pgxpool.Pool) *TransactionRepo {
	return &TransactionRepo{
		pool: pool,
	}
}

func (r *TransactionRepo) SaveTransaction(ctx context.Context, t models.Transaction) error {
	query := `
	INSERT INTO transactions(id, currency, amount, sourceID, destinationID, created_at)
	VALUES ($1,$2,$3,$4,$5,$6);
`
	_, err := r.pool.Exec(ctx, query, t.ID, t.Currency, t.Amount, t.SourceID, t.DestinationID, t.CreatedAt)
	if err != nil {
		return err
	}
	return nil
}
