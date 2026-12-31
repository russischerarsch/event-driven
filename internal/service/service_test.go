package service_test

import (
	"event-driven/internal/domain"
	"event-driven/internal/service"
	"event-driven/internal/service/mocks"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmailValidation_failed(t *testing.T) {
	m := mocks.NewRepository(t)
	svc := service.NewService(m)
	testCases := []struct {
		name    string
		input   string
		wantErr error
	}{
		{name: "long email", input: strings.Repeat("g", 30) + "@gmail.com", wantErr: domain.ErrLongEmail},
		{name: "'@' missing", input: "armenorgmail.com", wantErr: domain.ErrAtLack},
		{name: "'.' missing", input: "armengor@gmailcom", wantErr: domain.ErrDotLack},
		{name: "not latin symbols", input: "aremnдьд@gmail.com", wantErr: domain.ErrNotLatinSymbols},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := svc.CreateUser(t.Context(), tc.input)
			require.ErrorIs(t, err, domain.ErrInvalidEmail)
			require.Equal(t, id, 0)
		})
	}
}
