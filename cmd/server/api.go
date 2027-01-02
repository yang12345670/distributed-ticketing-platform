package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"ticketing/internal/booking"
	"ticketing/internal/queue"
)

type api struct {
	store           *booking.Store
	room            *queue.Queue
	key             []byte
	lastObservation atomic.Int64
}

func (a *api) handler(dist string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/session", a.session)
	mux.HandleFunc("GET /api/event", a.event)
	mux.HandleFunc("GET /api/queue", a.auth(a.poll))
	mux.HandleFunc("GET /api/orders", a.auth(a.list))
	mux.HandleFunc("POST /api/orders", a.auth(a.reserve))
	mux.HandleFunc("POST /api/orders/{id}/pay", a.auth(a.finish("paid")))
	mux.HandleFunc("POST /api/orders/{id}/cancel", a.auth(a.finish("cancelled")))
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if a.store.DB.PingContext(ctx) != nil || a.store.Redis.Ping(ctx).Err() != nil {
			fail(w, 503, "Reservations are temporarily unavailable.")
			return
		}
		reply(w, 200, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, r *http.Request) { fail(w, 404, "Endpoint not found.") })
	mux.Handle("GET /", http.FileServer(http.Dir(dist)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		mux.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}
func respond(w http.ResponseWriter, data any, err error) {
	switch {
	case err == nil:
		reply(w, 200, data)
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, booking.ErrConflict), errors.Is(err, booking.ErrState):
		fail(w, 409, err.Error())
	case errors.Is(err, booking.ErrNotFound):
		fail(w, 404, err.Error())
	default:
		slog.Error("request failed", "error", err)
		fail(w, 503, "Service temporarily unavailable. Please try again later.")
	}
}

// Anonymous signed passes avoid a database lookup for every queue heartbeat.
// Only the public random identifier is stored in Redis or order events.
func (a *api) sign(id string) string {
	mac := hmac.New(sha256.New, a.key)
	mac.Write([]byte(id))
	return hex.EncodeToString(mac.Sum(nil))
}
func (a *api) session(w http.ResponseWriter, _ *http.Request) {
	var b [32]byte
	rand.Read(b[:])
	id := hex.EncodeToString(b[:])
	reply(w, 200, map[string]string{"token": id + "." + a.sign(id)})
}

type authenticated func(http.ResponseWriter, *http.Request, string)

func (a *api) auth(next authenticated) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		id, mac, _ := strings.Cut(token, ".")
		if !ok || len(id) != 64 || !hmac.Equal([]byte(mac), []byte(a.sign(id))) {
			fail(w, 401, "Your session is no longer valid. Please rejoin the queue.")
			return
		}
		next(w, r, id)
	}
}

func (a *api) event(w http.ResponseWriter, r *http.Request) {
	seats, err := a.store.Seats(r.Context())
	respond(w, map[string]any{"title": "Tidal Echoes", "venue": "Grand Theater, Coastal Arts Center, Shanghai", "date": "2027-09-18T19:30:00+08:00", "price": booking.Price, "seats": seats}, err)
}
func (a *api) poll(w http.ResponseWriter, r *http.Request, id string) {
	state, err := a.room.Poll(r.Context(), id)
	respond(w, state, err)
}
func (a *api) list(w http.ResponseWriter, r *http.Request, id string) {
	orders, err := a.store.List(r.Context(), id)
	respond(w, orders, err)
}

var seatPattern = regexp.MustCompile(`^([A-Z]{1,2}([1-9]|1[0-2])|[A-Z]{3}[1-9])$`)
var keyPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{0,100}$`)

func (a *api) reserve(w http.ResponseWriter, r *http.Request, id string) {
	var in struct {
		SeatID string `json:"seatId"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
	decoder.DisallowUnknownFields()
	key := r.Header.Get("Idempotency-Key")
	if decoder.Decode(&in) != nil || decoder.Decode(new(any)) != io.EOF || !seatPattern.MatchString(in.SeatID) || !keyPattern.MatchString(key) {
		fail(w, 400, "Invalid seat or request parameters.")
		return
	}
	ctx := r.Context()
	ok, err := a.room.Allowed(ctx, id)
	if err != nil {
		respond(w, nil, err)
		return
	}
	if !ok {
		fail(w, 403, "Join the waiting room before reserving a seat.")
		return
	}
	start := time.Now()
	o, err := a.store.Reserve(ctx, id, in.SeatID, key)
	// Sample the shared latency signal at most once per 5 ms per replica.
	elapsed := time.Since(start)
	prev := a.lastObservation.Load()
	now := time.Now().UnixMilli()
	if (now < prev || now-prev >= 5) && a.lastObservation.CompareAndSwap(prev, now) {
		if e := a.room.Observe(ctx, elapsed); e != nil {
			slog.Warn("record queue latency", "error", e)
		}
	}
	respond(w, o, err)
}
func (a *api) finish(target string) authenticated {
	return func(w http.ResponseWriter, r *http.Request, id string) {
		o, err := a.store.Finish(r.Context(), id, r.PathValue("id"), target)
		if err == nil && target == "paid" && !o.Replayed {
			if e := a.room.Leave(r.Context(), id); e != nil {
				slog.Warn("queue lease will expire", "error", e)
			}
		}
		respond(w, o, err)
	}
}
