package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"ticketing/internal/booking"
	"ticketing/internal/events"
	"ticketing/internal/queue"
)

type httpTest struct {
	*testing.T
	h http.Handler
}

func (a httpTest) call(status int, method, path, token, body string, out any) {
	a.Helper()
	r := httptest.NewRequest(method, "/api/"+path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	a.h.ServeHTTP(w, r)
	if w.Code != status {
		a.Fatalf("%s %s expected %d got %d %s", method, path, status, w.Code, w.Body.String())
	}
	if out != nil {
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			a.Fatal(err)
		}
	}
}

func (a httpTest) session() string {
	var result struct{ Token string }
	a.call(200, "POST", "session", "", "", &result)
	return result.Token
}

func TestAuthenticationAndValidation(t *testing.T) {
	a := httpTest{t, (&api{key: []byte(rand.Text())}).handler(t.TempDir())}
	token := a.session()
	for _, bad := range []string{"", token + "x", token[:64], a.session()[:64] + token[64:]} {
		a.call(401, "GET", "orders", bad, "", nil)
	}
	for _, bad := range []string{"", `{"seatId":"A13"}`, `{"seatId":"A1","price":0}`, `{"seatId":"A1"}{}`, `{"seatId":"a2"}`} {
		a.call(400, "POST", "orders", token, bad, nil)
	}
}

func TestTicketJourney(t *testing.T) {
	dsn, addr, broker := os.Getenv("TEST_DSN"), os.Getenv("REDIS_ADDR"), os.Getenv("KAFKA_ADDR")
	if dsn == "" || addr == "" || broker == "" {
		t.Skip("requires isolated TEST_DSN, REDIS_ADDR and KAFKA_ADDR")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	key, err := booking.Init(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD"), DB: 13})
	defer c.Close()
	room := queue.NewWithLimits(c, 1, 100)
	store := &booking.Store{DB: db, Redis: c, HoldTTL: time.Minute}
	a := httpTest{t, (&api{store: store, key: key, room: room}).handler(t.TempDir())}
	first, other := a.session(), a.session()
	defer func() {
		for _, token := range []string{first, other} {
			user, _, _ := strings.Cut(token, ".")
			room.Leave(context.Background(), user)
			for _, stmt := range []string{
				"UPDATE seats SET order_id=NULL WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
				"DELETE FROM inbox WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
				"DELETE FROM order_projection WHERE owner=?",
				"DELETE FROM outbox WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
				"DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE owner=?)",
				"DELETE FROM orders WHERE owner=?",
			} {
				if _, err := db.Exec(stmt, user); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	var event struct{ Seats []booking.Seat }
	a.call(200, "GET", "event", "", "", &event)
	if len(event.Seats) != 96 || event.Seats[0].Status != "available" {
		t.Fatalf("invalid seats: %v", event.Seats)
	}
	const body = `{"seatId":"A1"}`
	a.call(403, "POST", "orders", first, body, nil)
	var line queue.Status
	a.call(200, "GET", "queue", first, "", &line)
	if !line.Admitted {
		t.Fatal("first user not admitted")
	}
	a.call(200, "GET", "queue", other, "", &line)
	if line.Admitted || line.Position != 1 {
		t.Fatal("queue limit ignored")
	}
	a.call(403, "POST", "orders", other, body, nil)
	var o booking.Order
	a.call(200, "POST", "orders", first, body, &o)
	if o.Status != "held" || o.Price != booking.Price {
		t.Fatalf("bad hold: %+v", o)
	}
	path := "orders/" + o.ID
	a.call(404, "POST", path+"/pay", other, "", nil)
	a.call(404, "POST", path+"/cancel", other, "", nil)
	var history []booking.Order
	a.call(200, "GET", "orders", other, "", &history)
	if len(history) != 0 {
		t.Fatal("foreign order visible")
	}
	a.call(200, "POST", path+"/cancel", first, "", &o)
	if o.Status != "cancelled" {
		t.Fatal("cancel failed")
	}
	a.call(409, "POST", path+"/pay", first, "", nil)
	a.call(200, "POST", "orders", first, body, &o)
	path = "orders/" + o.ID
	// Payment and inventory must commit even with the Kafka worker stopped.
	for range 2 {
		a.call(200, "POST", path+"/pay", first, "", &o)
		if o.Status != "paid" || o.TicketReady {
			t.Fatalf("bad payment: %+v", o)
		}
	}
	a.call(409, "POST", path+"/cancel", first, "", nil)
	a.call(200, "GET", "queue", other, "", &line)
	if !line.Admitted {
		t.Fatal("queue did not advance")
	}
	a.call(409, "POST", "orders", other, body, nil)
	a.call(200, "GET", "event", "", "", &event)
	if event.Seats[0].Status != "sold" {
		t.Fatal("paid seat not sold")
	}

	topic := "ticketing.journey." + rand.Text()
	t.Setenv("KAFKA_TOPIC", topic)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); events.Run(ctx, db, broker) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("worker did not stop")
		}
		client := &kafka.Client{Addr: kafka.TCP(broker), Timeout: 5 * time.Second}
		if _, err := client.DeleteTopics(t.Context(), &kafka.DeleteTopicsRequest{Topics: []string{topic}}); err != nil {
			t.Log(err)
		}
	}()
	for {
		a.call(200, "GET", "orders", first, "", &history)
		if len(history) != 2 || history[0].ID != o.ID || history[1].Status != "cancelled" {
			t.Fatalf("bad history: %+v", history)
		}
		var delivered int
		err = db.QueryRow("SELECT COUNT(*) FROM inbox WHERE order_id IN (?,?)", history[0].ID, history[1].ID).Scan(&delivered)
		if err != nil {
			t.Fatal(err)
		}
		if history[0].TicketReady && delivered == 4 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("ticket not recovered from outbox")
		case <-time.After(100 * time.Millisecond):
		}
	}
	a.call(200, "POST", path+"/pay", first, "", &o)
	if !o.TicketReady {
		t.Fatal("retry hid an issued ticket")
	}
	a.call(200, "GET", "event", "", "", &event)
	if event.Seats[0].Status != "sold" {
		t.Fatal("inventory changed after recovery")
	}
}
