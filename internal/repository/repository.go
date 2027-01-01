package repository

import (
	"context"
	"errors"
	"event-driven/internal/domain"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

const (
	ready         = "ready"
	violationCode = "23505"
)

func (r *Repository) CreateUser(ctx context.Context, user domain.User) (int, error) {
	query := `
	insert into users (email, status, created_at)
	values ($1,$2,$3)
	returning id
	`
	var id int
	err := r.pool.QueryRow(ctx, query, user.Email, user.Status, user.CreatedAt).Scan(&id)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == violationCode {
		return 0, domain.ErrAlreadyExists
	}
	if err != nil {
		return 0, err
	}
	return id, nil
}

func (r *Repository) CreateTask(ctx context.Context, email string) (int, error) {
	query := `
	insert into outbox (email, status)
	values ($1, $2)
	returning task_id
	`
	var taskID int
	if err := r.pool.QueryRow(ctx, query, email, ready).Scan(&taskID); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == violationCode {
			return 0, domain.ErrAlreadyExists
		}
		return 0, err
	}
	return taskID, nil
}
