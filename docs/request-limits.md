# Shared request limits

Soundstage checks signed sessions and client addresses against shared Redis quotas before processing protected requests. All Go replicas use the same signing key and Redis instance. The [HTTP checks](../cmd/server/ratelimit.go) select a policy by the matched route. The [Lua script](../cmd/server/ratelimit.lua) uses Redis time and updates the relevant buckets in one atomic call. Moving a session between replicas or IPs preserves its remaining session budget. Creating a new session still spends the address budget.

## Standard profile

The default profile applies the following limits. Each cell gives the refill rate in requests per second and the maximum initial burst. IPs get a larger burst to accommodate groups of buyers behind one network gateway.

| Operation | Signed session rate / burst | IP rate / burst |
|---|---:|---:|
| Create a session | — | 20 / 128 |
| Read the event and seats | — | 100 / 128 |
| Missing or invalid authentication | — | 2 / 24 |
| Join or renew a queue position | 2 / 8 | 200 / 256 |
| Reserve a seat | 1 / 4 | 100 / 128 |
| Read order history | 4 / 10 | 200 / 256 |
| Pay or cancel, shared budget | 2 / 6 | 100 / 128 |

Authentication runs before any session-specific admission decision. Invalid tokens share one per-address budget across authenticated routes. Only the public session ID from a verified token can select a session quota. IPv4-mapped IPv6 addresses normalize to IPv4. Native IPv6 clients share one bucket per /64. Redis keys contain keyed digests of the identities and expire after the refill or cooldown window. Static files, health probes and metrics stay outside these limits.

A rejected session attempt does not spend another buyer's IP quota. Three over-limit attempts in a ten-second window trigger a 15-second cooldown for that operation and scope. Further attempts during that cooldown leave its deadline unchanged. Other operations retain separate quotas so a reservation burst does not prevent checkout or order lookup.

A blocked request returns HTTP 429 with a whole-second `Retry-After` header before the operation starts. The client should wait at least that long. Changing the seat or idempotency key does not reset the budget. For a retry of the same reservation, preserve the original key so an earlier successful attempt can be reconciled. The browser waits before repeating reads, keeps the selected seat and key through a blocked hold, and requires a fresh click for any write retry.

If the shared limiter cannot reach Redis, session issuance, queue access and new reservations return 503. Buyers can still inspect their existing orders and seats, pay or cancel when MySQL is available. Invalid credentials still get 401. The checks can slow automated bursts and repeated invalid authentication. Shared IPs can still hit the same quota, and signed anonymous sessions do not establish a unique human identity.

## Client address handling

By default the API uses the direct TCP peer. It ignores forwarding headers from untrusted peers. Set `TRUSTED_PROXY_CIDRS` to a comma-separated list of trusted gateway networks only when a proxy controls access to the API. The server expects one valid IP in `X-Forwarded-For` from those peers and rejects ambiguous or missing values with HTTP 400.

The [cluster overlay](../compose.cluster.yaml) keeps app ports private and defaults to the local Docker range `172.16.0.0/12`. [Nginx](../deploy/nginx/gateway.inc) replaces incoming forwarding values with its observed remote address. For other networks, narrow the trusted list to the gateway addresses and isolate the application from direct clients. A gateway or NAT that collapses many addresses into one can cause buyers to share a limit.

## Verification and monitoring

Run the HTTP and concurrency tests against a disposable Redis server with database 13 available. Each test generates an independent namespace. These tests check simultaneous attempts through two Redis clients, rotating sessions, proxy handling, retry delays, cooldown expiry, store outages and bounded metrics.

```sh
REDIS_ADDR=127.0.0.1:6379 go test -race -count=1 -run TestRateLimit ./cmd/server
npm --prefix web test
```

To check a running local cluster, use the following command from the repository root. Use a quiet test deployment because this check briefly exhausts the client address quota for missing authentication. The script sends empty order payloads and never requests admission. It checks the initial burst, the 429 response, cooldown expiry, access from a second buyer and order history during the cooldown. The optional `GATEWAY_CONTAINER` setting uses the Docker CLI and private Nginx traces to require at least two observed upstreams per burst.

```sh
APP_PORT=18080 GATEWAY_CONTAINER=soundstage-cluster-gateway-1 node scripts/verify-limits.mjs
```

With metrics enabled, each API exports `ticketing_rate_limit_decisions_total` by operation, scope and outcome. Labels exclude addresses, tokens and order IDs. Use this Prometheus query to separate over-limit attempts from requests made during a cooldown.

```promql
sum by (operation, scope, outcome) (
  rate(ticketing_rate_limit_decisions_total{outcome=~"limited|cooldown"}[5m])
)
```

Watch `unavailable_allowed` and `unavailable_denied` outcomes for Redis errors, and `malformed` for unexpected proxy addresses or forwarding headers. The HTTP request counters also record status 429.

## Local load tests

For a dedicated local benchmark only, set `RATE_LIMIT_PROFILE=benchmark` on the Go servers. The process refuses this profile unless `HTTP_ADDR` is a literal loopback listener such as `127.0.0.1:18191`. The bulk load generator simulates many signed users behind a single local address. For loopback clients this profile omits shared address checks and all non-reservation quotas. It retains the individual reservation quota, authentication, queue admission and database checks. No request header selects this mode.

Keep every gateway for this test on loopback. Do not expose these processes through a public proxy. The standard demo, Docker cluster and recovery test use the standard profile. Throughput results from the benchmark profile exclude the cost of the omitted checks.
