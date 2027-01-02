package domain

import "errors"

var (
	ErrLongEmail           = errors.New("email is too long")
	ErrAtLack              = errors.New("missing '@'")
	ErrDotLack             = errors.New("missing '.'")
	ErrNotLatinSymbols     = errors.New("only latin symbols allowed")
	ErrInvalidEmail        = errors.New("invalid email")
	ErrAlreadyExists       = errors.New("already exists")
	ErrNoMessagesAvailable = errors.New("no available messages")
)
