package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/config"
)

var expectedTables = []string{
	"users",
	"restaurants",
	"menu_items",
	"riders",
	"orders",
	"order_items",
	"order_status_history",
	"dispatch_offers",
	"payments",
	"idempotency_keys",
	"processed_webhooks",
}

var expectedIndexes = []string{
	"uq_users_email_lower",
	"idx_restaurants_owner_id",
	"idx_menu_items_restaurant_avail",
	"idx_riders_available",
	"idx_orders_customer_created",
	"idx_orders_restaurant_status",
	"idx_orders_rider_active",
	"idx_orders_status_updated",
	"idx_order_items_order_id",
	"idx_order_status_history_order_created",
	"uq_dispatch_offers_one_pending_per_order",
	"uq_dispatch_offers_one_accepted_per_order",
	"idx_dispatch_offers_status_expires",
	"idx_dispatch_offers_rider_pending",
	"idx_idempotency_keys_expires_at",
	"idx_processed_webhooks_order_id",
	"idx_orders_batch_id",
}

var expectedConstraints = []string{
	"chk_riders_capacity",
	"chk_riders_last_coords_pair",
	"chk_order_status_history_actor",
	"uq_dispatch_offers_order_attempt",
	"chk_dispatch_offers_expiry",
	"uq_idempotency_key_user_endpoint",
	"chk_idempotency_keys_expiry",
	"chk_dispatch_offers_surge_multiplier",
	"chk_dispatch_offers_detour_km",
}

var expectedColumns = []struct {
	table  string
	column string
}{
	{"dispatch_offers", "surge_multiplier"},
	{"dispatch_offers", "detour_km"},
	{"orders", "batch_id"},
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Printf("migrate error: %v", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	dir := fs.String("dir", "migrations", "directory containing SQL migration files")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if fs.NArg() != 1 {
		return errors.New("usage: migrate [-dir migrations] <up|down|verify>")
	}
	cmd := fs.Arg(0)

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}

	switch cmd {
	case "up":
		return applyMigrations(ctx, pool, *dir, false)
	case "down":
		return applyMigrations(ctx, pool, *dir, true)
	case "verify":
		return verifySchema(ctx, pool)
	default:
		return fmt.Errorf("unknown command %q (expected up, down, or verify)", cmd)
	}
}

func applyMigrations(ctx context.Context, pool *pgxpool.Pool, dir string, down bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read migrations dir %q: %w", dir, err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		isDown := strings.HasSuffix(name, ".down.sql")
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		if down == isDown {
			files = append(files, name)
		}
	}

	sort.Strings(files)
	if down {
		for i, j := 0, len(files)-1; i < j; i, j = i+1, j-1 {
			files[i], files[j] = files[j], files[i]
		}
	}

	if len(files) == 0 {
		return fmt.Errorf("no matching SQL files found in %q (down=%t)", dir, down)
	}

	for _, name := range files {
		path := filepath.Join(dir, name)
		sqlBytes, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
			return fmt.Errorf("execute %s: %w", path, err)
		}
		log.Printf("applied %s", path)
	}
	return nil
}

func verifySchema(ctx context.Context, pool *pgxpool.Pool) error {
	var missing []string

	for _, table := range expectedTables {
		var exists bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM information_schema.tables
				WHERE table_schema = 'public' AND table_name = $1
			)`, table).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check table %s: %w", table, err)
		}
		if !exists {
			missing = append(missing, "table:"+table)
		}
	}

	for _, idx := range expectedIndexes {
		var exists bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_indexes
				WHERE schemaname = 'public' AND indexname = $1
			)`, idx).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check index %s: %w", idx, err)
		}
		if !exists {
			missing = append(missing, "index:"+idx)
		}
	}

	for _, con := range expectedConstraints {
		var exists bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_constraint c
				JOIN pg_namespace n ON n.oid = c.connamespace
				WHERE n.nspname = 'public' AND c.conname = $1
			)`, con).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check constraint %s: %w", con, err)
		}
		if !exists {
			missing = append(missing, "constraint:"+con)
		}
	}

	for _, col := range expectedColumns {
		var exists bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM information_schema.columns
				WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2
			)`, col.table, col.column).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check column %s.%s: %w", col.table, col.column, err)
		}
		if !exists {
			missing = append(missing, "column:"+col.table+"."+col.column)
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf("schema verification failed; missing: %s", strings.Join(missing, ", "))
	}

	log.Printf("schema verification passed: %d tables, %d indexes, %d named constraints, %d additive columns",
		len(expectedTables), len(expectedIndexes), len(expectedConstraints), len(expectedColumns))
	return nil
}
