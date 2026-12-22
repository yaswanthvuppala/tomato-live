package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/server"
)

const (
	startupTimeout  = 10 * time.Second
	shutdownTimeout = 10 * time.Second
)

func main() {
	if err := run(); err != nil {
		log.Printf("fatal: %v", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	initCtx, initCancel := context.WithTimeout(ctx, startupTimeout)
	defer initCancel()

	db, err := database.New(initCtx, cfg)
	if err != nil {
		return fmt.Errorf("initialize databases: %w", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("error closing database clients: %v", err)
		}
	}()

	apiServer, err := server.NewServer(cfg, db)
	if err != nil {
		return fmt.Errorf("create http server: %w", err)
	}
	errCh := make(chan error, 1)

	go func() {
		log.Printf("Tomato Live listening on %s (env=%s)", apiServer.Addr, cfg.AppEnv)
		if err := apiServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("http server error: %w", err)
	case <-ctx.Done():
		log.Println("shutting down gracefully, press Ctrl+C again to force")
		stop()
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	if err := apiServer.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("graceful shutdown failed: %w", err)
	}

	log.Println("Graceful shutdown complete.")
	return nil
}
