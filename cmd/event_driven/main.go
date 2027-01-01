package main

import (
	"context"
	"errors"
	"event-driven/internal/kafka"
	"event-driven/internal/repository"
	"event-driven/internal/service"
	"event-driven/internal/transport"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

const (
	stopTimeout = 5 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		log.Printf("dsn is empty")

	}
	pool, err := repository.NewConnection(ctx, dsn)
	if err != nil {
		log.Printf("create pool: %v", err)

	}
	defer pool.Close()

	repo := repository.NewRepository(pool)
	service := service.NewService(repo)
	handlers := transport.NewHandlers(service)
	h := transport.NewRouter(handlers)

	kcfg := kafka.SetupKafkaConfig()
	_ = kafka.NewProducer(kcfg)
	_ = kafka.NewConsumer(kcfg)

	m, err := migrate.New("file://migrations", dsn)
	if err != nil {
		log.Printf("create migration: %v", err)

	}
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		log.Printf("migrate up: %v", err)

	}
	m.Close()

	server := http.Server{
		Addr:    ":8080",
		Handler: h,
	}
	log.Printf("server is ready to accept connections")
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("listen and serve: %v", err)
		stop()
	}

	<-ctx.Done()
	log.Printf("stop signal received")

	stopCtx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	if err := server.Shutdown(stopCtx); err != nil {
		log.Printf("server shutdown: %v", err)
	}

	log.Printf("server stopped")
}
