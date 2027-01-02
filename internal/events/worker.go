package events

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

const batchLimit = 512

// Run blocks until ctx is cancelled. Every replica may run a worker against
// the same database and Kafka topic. Producers and consumers retry separately.
func Run(ctx context.Context, db *sql.DB, broker string) {
	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "ticketing.orders.v1"
	}
	brokers := strings.Split(broker, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
		if brokers[i] == "" {
			log.Print("events: invalid KAFKA_ADDR")
			return
		}
	}
	replication := 1
	if raw := os.Getenv("KAFKA_REPLICATION_FACTOR"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 16)
		if err != nil || n < 1 {
			log.Print("events: invalid KAFKA_REPLICATION_FACTOR")
			return
		}
		replication = int(n)
	}
	client := &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 5 * time.Second}
	for {
		resp, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
			Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 3, ReplicationFactor: replication}},
		})
		if err == nil {
			err = resp.Errors[topic]
		}
		if err == nil || errors.Is(err, kafka.TopicAlreadyExists) {
			break
		}
		if !backoff(ctx, "create topic", err) {
			return
		}
	}
	writer := &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{},
		// Compress the repeated snapshot fields per partition, keeping the
		// outbox bytes and the consumer's exact payload check unchanged.
		Compression: kafka.Lz4, RequiredAcks: kafka.RequireAll,
		BatchSize: batchLimit, BatchTimeout: 5 * time.Millisecond,
		MaxAttempts: 2, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	}
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: topic, GroupID: topic + ".projection",
		MaxWait: 250 * time.Millisecond, StartOffset: kafka.FirstOffset, QueueCapacity: 4 * batchLimit,
		// A broker outage can prevent a shutting-down consumer from leaving its
		// group. Bound how long its replacement waits for a missed heartbeat.
		HeartbeatInterval: 2 * time.Second, SessionTimeout: 10 * time.Second,
	})
	defer reader.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		consume(ctx, db, reader)
	}()
	for ctx.Err() == nil {
		n, err := publish(ctx, db, writer)
		if err != nil {
			if !backoff(ctx, "publish", err) {
				break
			}
		} else if n < batchLimit {
			// Give short bursts a chance to coalesce. Full batches drain immediately.
			pause := 25 * time.Millisecond
			if n == 0 {
				pause = 50 * time.Millisecond
			}
			select {
			case <-ctx.Done():
			case <-time.After(pause):
			}
		}
	}
	<-done
}

func backoff(ctx context.Context, op string, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	log.Printf("events: %s: %v; retrying", op, err)
	select {
	case <-ctx.Done():
		return false
	case <-time.After(time.Second):
		return true
	}
}

type publisher interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

func publish(ctx context.Context, db *sql.DB, w publisher) (int, error) {
	// A short lease distributes batches without holding MySQL locks over
	// network I/O. Even an acknowledged publication is retried if the inbox
	// was never committed (relay crash, message loss, or consumer downtime).
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id,order_id,payload FROM outbox
		WHERE next_attempt<=UTC_TIMESTAMP(6)
		ORDER BY next_attempt,id LIMIT ? FOR UPDATE SKIP LOCKED`, batchLimit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var ids []any
	var batch []kafka.Message
	for rows.Next() {
		var id uint64
		var m kafka.Message
		if err := rows.Scan(&id, &m.Key, &m.Value); err != nil {
			return 0, err
		}
		ids = append(ids, id)
		batch = append(batch, m)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	in := " WHERE id IN (" + repeated("?", len(ids)) + ")"
	if _, err := tx.ExecContext(ctx, `UPDATE outbox SET next_attempt=UTC_TIMESTAMP(6)+INTERVAL 10 SECOND`+in, ids...); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	spans := traceBatch(ctx, batch, true)
	err = w.WriteMessages(ctx, batch...)
	finishBatch(spans, err)
	if err != nil {
		return 0, err
	}
	// The consumer records delivery in the same commit as the inbox and
	// projection. A separate publisher write would race that commit and
	// still could not clear the lease safely in the absence of a receipt.
	return len(batch), nil
}

func consume(ctx context.Context, db *sql.DB, r *kafka.Reader) {
	for ctx.Err() == nil {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if !backoff(ctx, "fetch", err) {
				return
			}
			continue
		}
		// Bound the wait on quiet topics. Once fetched, every message stays
		// in the batch until its transaction commits or this reader stops.
		batch := []kafka.Message{m}
		payloads := [][]byte{m.Value}
		window, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
		for len(batch) < batchLimit {
			next, fetchErr := r.FetchMessage(window)
			if fetchErr != nil {
				if window.Err() == nil {
					log.Printf("events: fetch during batch: %v", fetchErr)
				}
				break
			}
			batch = append(batch, next)
			payloads = append(payloads, next.Value)
		}
		cancel()

		// Never fetch and commit a later offset while a database write is
		// outstanding. A failed offset commit is safe to replay via the inbox.
		for {
			spans := traceBatch(ctx, batch, false)
			err = apply(ctx, db, payloads...)
			finishBatch(spans, err)
			if err == nil {
				break
			}
			if !backoff(ctx, "project", err) {
				return
			}
		}
		if err := r.CommitMessages(ctx, batch...); err != nil && ctx.Err() == nil {
			log.Printf("events: commit offset: %v", err)
		}
	}
}
