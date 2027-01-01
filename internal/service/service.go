package service

import (
	"context"
	"event-driven/internal/domain"
	"fmt"
	"strings"
	"time"
)

type Repository interface {
	CreateUser(ctx context.Context, user domain.User) (int, error)
	CreateTask(ctx context.Context, email string) (int, error)
}

type Service struct {
	repository Repository
}

func NewService(repo Repository) *Service {
	return &Service{repository: repo}
}

const (
	processing = "processing"
	proceed    = "proceed"
	failed     = "failed"
	ready      = "ready"
)

func (s *Service) CreateTask(ctx context.Context, email string) (int, error) {
	if err := validateEmail(email); err != nil {
		return 0, err
	}
	id, err := s.repository.CreateTask(ctx, email)
	if err != nil {
		return 0, err
	}
	return id, nil
}

func (s *Service) CreateUser(ctx context.Context, email string) (int, error) {
	if err := validateEmail(email); err != nil {
		return 0, fmt.Errorf("%w: %w", domain.ErrInvalidEmail, err)
	}
	user := domain.User{
		Email:     email,
		Status:    ready,
		CreatedAt: time.Now().UTC(),
	}
	id, err := s.repository.CreateUser(ctx, user)
	if err != nil {
		return 0, err
	}
	return id, nil
}

func validateEmail(email string) error {
	if len(email) > 35 {
		return domain.ErrLongEmail
	}
	if ok := strings.Contains(email, "@"); !ok {
		return domain.ErrAtLack
	}
	if ok := strings.Contains(email, "."); !ok {
		return domain.ErrDotLack
	}
	for _, v := range email {
		if (v >= 'a' && v <= 'z') || (v >= 'A' && v <= 'Z') || (v >= '0' && v <= '9') {
			continue
		}
		if v == '@' || v == '.' || v == '_' || v == '-' {
			continue
		}
		return domain.ErrNotLatinSymbols
	}
	return nil
}
