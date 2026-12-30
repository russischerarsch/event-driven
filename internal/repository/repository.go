package repository

import (
	"context"
	"event-driven/internal/domain"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) CreateUser(ctx context.Context, user domain.User) (int, error) {
	query := `
	insert into users (email, status, created_at)
	values ($1,$2,$3)
	returning id
	`
	var id int
	err := r.pool.QueryRow(ctx, query, user.Email, user.Status, user.CreatedAt).Scan(&id)
	if err != nil {
		return 0, err
	}
	return id, nil
}
