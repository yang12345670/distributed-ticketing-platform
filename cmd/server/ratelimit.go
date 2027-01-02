package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

//go:embed ratelimit.lua
var rateLimitLua string

var checkLimits = redis.NewScript(rateLimitLua)

type requestLimits struct {
	*prometheus.CounterVec
	client    *redis.Client
	key       []byte
	proxies   []netip.Prefix
	benchmark bool
}

func newRequestLimits(client *redis.Client, key []byte) *requestLimits {
	limits, err := configureLimits(client, key, setting("HTTP_ADDR", "127.0.0.1:8080"),
		os.Getenv("TRUSTED_PROXY_CIDRS"), os.Getenv("RATE_LIMIT_PROFILE"))
	if err != nil {
		log.Fatal(err)
	}
	return limits
}

func configureLimits(client *redis.Client, key []byte, addr, proxies, profile string) (*requestLimits, error) {
	l := &requestLimits{
		client: client, key: key,
		CounterVec: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ticketing_rate_limit_decisions_total",
			Help: "Request limit decisions by operation, scope and outcome.",
		}, []string{"operation", "scope", "outcome"}),
	}
	switch profile {
	case "", "standard":
	case "benchmark":
		listen, err := netip.ParseAddrPort(addr)
		if err != nil || !listen.Addr().IsLoopback() {
			return nil, fmt.Errorf("RATE_LIMIT_PROFILE=benchmark requires a literal loopback HTTP_ADDR")
		}
		l.benchmark = true
	default:
		return nil, fmt.Errorf("RATE_LIMIT_PROFILE must be standard or benchmark")
	}
	if proxies != "" {
		for _, raw := range strings.Split(proxies, ",") {
			p, err := netip.ParsePrefix(strings.TrimSpace(raw))
			if err != nil || p.Bits() == 0 || p.Addr().Is4In6() {
				return nil, fmt.Errorf("invalid TRUSTED_PROXY_CIDRS entry %q", raw)
			}
			l.proxies = append(l.proxies, p.Masked())
		}
	}
	l.WithLabelValues("reserve", "all", "allowed").Add(0)
	return l, nil
}

// Nginx replaces X-Forwarded-For with a single address. Ignore it entirely
// for direct connections and reject ambiguous input from a trusted proxy.
func (l *requestLimits) source(r *http.Request) (netip.Addr, bool) {
	remote, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return netip.Addr{}, false
	}
	peer := remote.Addr().Unmap().WithZone("")
	for _, p := range l.proxies {
		if p.Contains(peer) {
			headers := r.Header.Values("X-Forwarded-For")
			if len(headers) != 1 {
				return netip.Addr{}, false
			}
			addr, err := netip.ParseAddr(headers[0])
			if err != nil || addr.Zone() != "" {
				return netip.Addr{}, false
			}
			return addr.Unmap(), true
		}
	}
	return peer, true
}

// Addresses and session IDs never appear in the rate-limit keys or labels.
// Group temporary IPv6 client addresses by their /64 prefix.
func (l *requestLimits) bucket(operation, scope, subject string) string {
	mac := hmac.New(sha256.New, l.key)
	mac.Write([]byte("ticketing/limits/" + scope + "/" + subject))
	return "ticket:{limits}:" + operation + ":" + scope + ":" + hex.EncodeToString(mac.Sum(nil)[:16])
}

type quota struct {
	intervalMS int
	burst      int
}

type policy struct {
	operation   string
	session, ip quota
	// Redis outages must still allow buyers to inspect and settle orders.
	passOnError bool
}

func policyFor(pattern, id string) policy {
	switch pattern {
	case "POST /api/session":
		return policy{"issue", quota{}, quota{50, 128}, false}
	case "GET /api/event":
		return policy{"event", quota{}, quota{10, 128}, true}
	}
	if id == "" {
		return policy{"invalid_auth", quota{}, quota{500, 24}, true}
	}
	switch pattern {
	case "GET /api/queue":
		return policy{"queue", quota{500, 8}, quota{5, 256}, false}
	case "POST /api/orders":
		return policy{"reserve", quota{1000, 4}, quota{10, 128}, false}
	case "GET /api/orders":
		return policy{"history", quota{250, 10}, quota{5, 256}, true}
	default:
		return policy{"checkout", quota{500, 6}, quota{10, 128}, true}
	}
}

func (l *requestLimits) permit(w http.ResponseWriter, r *http.Request, id string) bool {
	// API unit tests can construct handlers without external services.
	if l == nil {
		return true
	}
	p := policyFor(r.Pattern, id)
	source, ok := l.source(r)
	if !ok {
		l.WithLabelValues(p.operation, "ip", "malformed").Inc()
		fail(w, http.StatusBadRequest, "Invalid client address.")
		return false
	}
	// A dedicated loopback load client multiplexes many users on one IP.
	// Keep the individual hold budget even for synthetic buyers.
	benchmark := l.benchmark && source.IsLoopback()
	if benchmark && p.operation != "reserve" {
		l.WithLabelValues(p.operation, "benchmark", "skipped").Inc()
		return true
	}
	keys := make([]string, 0, 2)
	args := make([]any, 0, 4)
	if p.session.burst > 0 {
		keys = append(keys, l.bucket(p.operation, "session", id))
		args = append(args, p.session.intervalMS, p.session.burst)
	}
	if !benchmark {
		if source.Is6() {
			source = netip.PrefixFrom(source, 64).Masked().Addr()
		}
		keys = append(keys, l.bucket(p.operation, "ip", source.String()))
		args = append(args, p.ip.intervalMS, p.ip.burst)
	}

	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	result, err := checkLimits.Run(ctx, l.client, keys, args...).Int64Slice()
	if err != nil || len(result) != 3 {
		if r.Context().Err() != nil {
			return false
		}
		if p.passOnError {
			l.WithLabelValues(p.operation, "store", "unavailable_allowed").Inc()
			return true
		}
		l.WithLabelValues(p.operation, "store", "unavailable_denied").Inc()
		fail(w, http.StatusServiceUnavailable, "Reservations are temporarily unavailable.")
		return false
	}
	if result[0] == 0 {
		l.WithLabelValues(p.operation, "all", "allowed").Inc()
		return true
	}
	scope, reason := "ip", "limited"
	if p.session.burst > 0 && result[0] == 1 {
		scope = "session"
	}
	if result[2] != 0 {
		reason = "cooldown"
	}
	l.WithLabelValues(p.operation, scope, reason).Inc()
	seconds := strconv.FormatInt((result[1]+999)/1000, 10)
	w.Header().Set("Retry-After", seconds)
	fail(w, http.StatusTooManyRequests, "Too many requests. Please wait "+seconds+"s before retrying.")
	return false
}
