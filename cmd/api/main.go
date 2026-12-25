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
	shutdownTimeout = 15 * time.Second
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
	// Safety net if startup fails before explicit ordered shutdown runs.
	defer func() {
		db.ClosePostgres()
		if err := db.CloseRedis(); err != nil {
			log.Printf("error closing redis client: %v", err)
		}
	}()

	app, err := server.NewApp(cfg, db)
	if err != nil {
		return fmt.Errorf("create http server: %w", err)
	}

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	if app.RidersService != nil {
		wg.Add(2)
		go func() {
			defer wg.Done()
			app.RidersService.StartSnapshotSync(workerCtx, riders.DefaultSnapshotSyncInterval)
		}()
		go func() {
			defer wg.Done()
			app.RidersService.StartStaleRiderReaper(workerCtx, riders.DefaultStaleCheckInterval, riders.AliveTTL)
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

	// Shutdown sequence: cancel background workers -> HTTP Shutdown (15s) -> wg.Wait() -> db.Close -> redis.Close.
	cancelWorkers()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()
	if err := app.HTTPServer.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = fmt.Errorf("graceful shutdown failed: %w", err)
	}

	wg.Wait()
	db.ClosePostgres()
	if err := db.CloseRedis(); err != nil && runErr == nil {
		runErr = fmt.Errorf("close redis failed: %w", err)
	}

	if runErr != nil {
		return runErr
	}
	log.Println("Graceful shutdown complete.")
	return nil
}
