package domain

import "time"

type User struct {
	Email     string
	CreatedAt time.Time
	UpdatedAt *time.Time
	Status    string
}

type Message struct {
	TaskID    int
	Email     string
	UserID    int
	Status    string
	CreatedAt time.Time
	Attempts  int
}
