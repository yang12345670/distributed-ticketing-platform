package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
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
	"ticketing/internal/telemetry"
)

type api struct {
	store           *booking.Store
	room            *queue.Queue
	key             []byte
	lastObservation atomic.Int64
	limits          *requestLimits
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
// Only the public identifier is stored in Redis or order events.
func (a *api) sign(id string) string {
	mac := hmac.New(sha256.New, a.key)
	mac.Write([]byte(id))
	return hex.EncodeToString(mac.Sum(nil))
}

// Keep buyers joining together close in the owner and active-hold indexes.
// A millisecond prefix is only a storage hint. FIFO admission uses Redis
// sequence numbers. The 26 random bytes and signature are independent of it.
func sessionID(now time.Time) string {
	var b [32]byte
	binary.BigEndian.PutUint64(b[:8], uint64(now.UnixMilli())<<16)
	rand.Read(b[6:])
	return hex.EncodeToString(b[:])
}

func (a *api) session(w http.ResponseWriter, r *http.Request) {
	if !a.limits.permit(w, r, "") {
		return
	}
	id := sessionID(time.Now())
	reply(w, 200, map[string]string{"token": id + "." + a.sign(id)})
}

type authenticated func(http.ResponseWriter, *http.Request, string)

func (a *api) auth(next authenticated) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		id, mac, _ := strings.Cut(token, ".")
		if !ok || len(id) != 64 || !hmac.Equal([]byte(mac), []byte(a.sign(id))) {
			if !a.limits.permit(w, r, "") {
				return
			}
			fail(w, 401, "Your session is no longer valid. Please rejoin the queue.")
			return
		}
		if a.limits.permit(w, r, id) {
			next(w, r, id)
		}
	}
}

func (a *api) event(w http.ResponseWriter, r *http.Request) {
	if !a.limits.permit(w, r, "") {
		return
	}
	seats, err := a.store.Seats(r.Context())
	respond(w, map[string]any{"title": "Tidal Echoes", "venue": "Grand Theater, Coastal Arts Center, Shanghai", "date": "2027-09-18T19:30:00+08:00", "price": booking.Price, "seats": seats}, err)
}
func (a *api) poll(w http.ResponseWriter, r *http.Request, id string) {
	poll, done := telemetry.Child(r.Context(), "redis.queue")
	state, err := a.room.Poll(poll, id)
	done(err)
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
	check, done := telemetry.Child(ctx, "redis.admission")
	ok, err := a.room.Allowed(check, id)
	done(err)
	if err != nil {
		respond(w, nil, err)
		return
	}
	if !ok {
		fail(w, 403, "Join the waiting room before reserving a seat.")
		return
	}
	start := time.Now()
	bookingCtx, finish := telemetry.Child(ctx, "booking.reserve")
	o, err := a.store.Reserve(bookingCtx, id, in.SeatID, key)
	finish(err)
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
		checkout, done := telemetry.Child(r.Context(), "booking."+target)
		o, err := a.store.Finish(checkout, id, r.PathValue("id"), target)
		done(err)
		if err == nil && target == "paid" && !o.Replayed {
			if e := a.room.Leave(r.Context(), id); e != nil {
				slog.Warn("queue lease will expire", "error", e)
			}
		}
		respond(w, o, err)
	}
}
