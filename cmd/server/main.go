package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/booking"
	"ticketing/internal/events"
	"ticketing/internal/queue"
	"ticketing/internal/telemetry"
)

func setting(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
func positive(name string, fallback int) int {
	value, err := strconv.Atoi(setting(name, strconv.Itoa(fallback)))
	if err != nil || value < 1 || value > 10000000 {
		log.Fatalf("invalid %s", name)
	}
	return value
}

// During a sale, keep the next expiry sweep close enough to avoid building
// a large wave of overdue holds. Idle and failed sweeps poll less often.
func expiryDelay(released int, err error) time.Duration {
	if err != nil {
		return time.Second
	}
	if released > 0 {
		return 15 * time.Millisecond
	}
	return 100 * time.Millisecond
}

func main() {
	cfg, err := mysql.ParseDSN(setting("MYSQL_DSN", "ticket:ticket@tcp(127.0.0.1:3306)/ticket"))
	if err != nil {
		log.Fatal(err)
	}
	// The driver can safely encode parameters for the default utf8mb4
	// connection without preparing and closing a statement per call.
	cfg.InterpolateParams = true
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Timeout = 3 * time.Second
	cfg.ReadTimeout = 8 * time.Second
	cfg.WriteTimeout = 8 * time.Second
	connector, err := mysqlConnector(cfg)
	if err != nil {
		log.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	poolSize := positive("MYSQL_POOL_SIZE", 40)
	db.SetMaxOpenConns(poolSize)
	db.SetMaxIdleConns(poolSize)
	db.SetConnMaxLifetime(5 * time.Minute)
	client := redisClient()
	defer client.Close()
	if raw := os.Getenv("REDIS_BATCH_US"); raw != "" && raw != "0" {
		window := positive("REDIS_BATCH_US", 500)
		if window > 2000 {
			log.Fatal("REDIS_BATCH_US must be between 0 and 2000")
		}
		client.AddHook(&redisPipeline{client: client, window: time.Duration(window) * time.Microsecond})
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "reconcile" {
		os.Exit(runFullReconciliation(ctx, db))
	}
	key, err := booking.Init(ctx, db)
	if err != nil {
		log.Fatal("database initialization: ", err)
	}
	store := &booking.Store{DB: db, Redis: client, HoldTTL: time.Duration(positive("HOLD_SECONDS", 300)) * time.Second}
	if raw := os.Getenv("RESERVATION_BATCH_MS"); raw != "" && raw != "0" {
		ms := positive("RESERVATION_BATCH_MS", 4)
		if ms > 20 {
			log.Fatal("RESERVATION_BATCH_MS must be between 0 and 20")
		}
		store.BatchWindow = time.Duration(ms) * time.Millisecond
	}
	room := queue.NewWithLimits(client, positive("QUEUE_MAX_ACTIVE", 100), positive("QUEUE_RATE", 20))
	if lease := positive("QUEUE_LEASE_SECONDS", 20); lease != 20 {
		if err := room.SetLease(time.Duration(lease) * time.Second); err != nil {
			log.Fatal(err)
		}
	}
	app := &api{store: store, room: room, key: key, limits: newRequestLimits(client, key)}
	handler := app.handler(setting("WEB_DIST", "web/dist"))
	provider, err := telemetry.Configure(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if provider != nil {
		handler = traceAPI(handler)
		defer func() {
			flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := provider.Shutdown(flush); err != nil {
				slog.Warn("flush traces", "error", err)
			}
		}()
	}
	var workers sync.WaitGroup
	audit := startReconciliation(ctx, db, &workers)
	if os.Getenv("METRICS_ENABLED") == "1" {
		handler = instrument(handler, stateCollector{db, room}, app.limits, audit)
	}
	srv := &http.Server{Addr: setting("HTTP_ADDR", "127.0.0.1:8080"), Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}

	workers.Go(func() { events.Run(ctx, db, setting("KAFKA_ADDR", "127.0.0.1:9092")) })
	workers.Go(func() {
		for ctx.Err() == nil {
			released, err := store.Expire(ctx)
			if err != nil && ctx.Err() == nil {
				slog.Error("expire holds", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(expiryDelay(released, err)):
			}
		}
	})
	go func() {
		slog.Info("ticketing server", "address", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		slog.Warn("shutdown", "error", err)
	}
	workers.Wait()
}
