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
	const poolSize = 50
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
	room := queue.NewWithLimits(client, positive("QUEUE_MAX_ACTIVE", 100), positive("QUEUE_RATE", 20))
	app := &api{store: store, room: room, key: key}
	srv := &http.Server{Addr: setting("HTTP_ADDR", "127.0.0.1:8080"), Handler: app.handler(setting("WEB_DIST", "web/dist")),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	var workers sync.WaitGroup
	workers.Go(func() { events.Run(ctx, db, setting("KAFKA_ADDR", "127.0.0.1:9092")) })
	workers.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for ctx.Err() == nil {
			if err := store.Expire(ctx); err != nil && ctx.Err() == nil {
				slog.Error("expire holds", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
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
