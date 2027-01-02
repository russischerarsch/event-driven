package repository

import (
	"context"
	"errors"
	"event-driven/internal/domain"

	"github.com/jackc/pgx/v5"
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

func (r *Repository) IncrementAttempts(ctx context.Context, taskID int) error {
	query := `
	update outbox
	set attempts = attempts + 1
	where task_id = $1
	`
	if _, err := r.pool.Exec(ctx, query, taskID); err != nil {
		return err
	}
	return nil
}

func (r *Repository) SetStatusReady(ctx context.Context) error {
	query := `
	update outbox
	set status = 'ready', processing_at = null
	where status = 'processing' and proccesing_at < now() - interval '5 minutes'
	`
	if _, err := r.pool.Exec(ctx, query); err != nil {
		return err
	}
	return nil
}

func (r *Repository) GetMessage(ctx context.Context) (domain.Message, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	defer tx.Rollback(ctx)
	if err != nil {
		return domain.Message{}, err
	}
	selectQuery := `
	select task_id, user_id, email, created_at, status, attempts from outbox
	where status = 'ready'
	order by asc created_at
	limit 1
	for update skip locked
	`
	var msg domain.Message
	err = tx.QueryRow(ctx, selectQuery).Scan(
		&msg.TaskID,
		&msg.UserID,
		&msg.Email,
		&msg.CreatedAt,
		&msg.Status,
		&msg.Attempts)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Message{}, domain.ErrNoMessagesAvailable
		}
		return domain.Message{}, err
	}
	updateQuery := `
	update outbox
	set status = 'processing', processing_at = now()
	where task_id = $1
	`
	if _, err := tx.Exec(ctx, updateQuery, msg.TaskID); err != nil {
		return domain.Message{}, err
	}
	tx.Commit(ctx)
	return msg, nil
}

func (r *Repository) SetMessageStatus(ctx context.Context, taskID int, status string) error {
	query := `
	update outbox
	set status = $1
	where task_id = $2
	`
	if _, err := r.pool.Exec(ctx, query, status, taskID); err != nil {
		return err
	}
	return nil
}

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
