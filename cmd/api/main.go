package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/riders"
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

	app, err := server.NewApp(cfg, db)
	if err != nil {
		return fmt.Errorf("create http server: %w", err)
	}

	// Background workers share workerCtx and stop cleanly after HTTP requests finish draining.
	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	if app.RidersService != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			app.RidersService.StartSnapshotSync(workerCtx, riders.DefaultSnapshotSyncInterval)
		}()
	}
	if app.DispatchWorker != nil {
		wg.Add(2)
		go func() {
			defer wg.Done()
			app.DispatchWorker.StartWorker(workerCtx)
		}()
		go func() {
			defer wg.Done()
			app.DispatchWorker.StartReaper(workerCtx)
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("Tomato Live listening on %s (env=%s)", app.HTTPServer.Addr, cfg.AppEnv)
		if err := app.HTTPServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	var runErr error
	select {
	case err := <-errCh:
		runErr = fmt.Errorf("http server error: %w", err)
	case <-ctx.Done():
		log.Println("shutting down gracefully, press Ctrl+C again to force")
		stop()
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	if err := app.HTTPServer.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = fmt.Errorf("graceful shutdown failed: %w", err)
	}

	cancelWorkers()
	wg.Wait()

	if runErr != nil {
		return runErr
	}
	log.Println("Graceful shutdown complete.")
	return nil
}
