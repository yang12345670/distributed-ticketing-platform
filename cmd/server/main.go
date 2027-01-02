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
	"github.com/redis/go-redis/v9"
	"ticketing/internal/booking"
	"ticketing/internal/events"
	"ticketing/internal/queue"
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
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		log.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	poolSize := positive("MYSQL_POOL_SIZE", 40)
	db.SetMaxOpenConns(poolSize)
	db.SetMaxIdleConns(poolSize)
	db.SetConnMaxLifetime(5 * time.Minute)
	client := redis.NewClient(&redis.Options{Addr: setting("REDIS_ADDR", "127.0.0.1:6379"), Password: os.Getenv("REDIS_PASSWORD"), ContextTimeoutEnabled: true})
	defer client.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
	app := &api{store: store, room: room, key: key}
	handler := app.handler(setting("WEB_DIST", "web/dist"))
	if os.Getenv("METRICS_ENABLED") == "1" {
		handler = instrument(handler, stateCollector{db, room})
	}
	srv := &http.Server{Addr: setting("HTTP_ADDR", "127.0.0.1:8080"), Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	var workers sync.WaitGroup
	workers.Go(func() { events.Run(ctx, db, setting("KAFKA_ADDR", "127.0.0.1:9092")) })
	workers.Go(func() {
		for ctx.Err() == nil {
			delay := 100 * time.Millisecond
			if err := store.Expire(ctx); err != nil && ctx.Err() == nil {
				slog.Error("expire holds", "error", err)
				delay = time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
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
