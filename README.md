# Soundstage | Distributed Ticketing Platform

Soundstage is a concert booking demo built with Go, React, and TypeScript. The demo features **Tidal Echoes** at the Grand Theater in Shanghai's Coastal Arts Center. The venue has 96 seats, each priced at CNY 380. You can buy multiple tickets in one browser session and hold one seat at a time.

**Payments are simulated.** Soundstage never collects card details or charges money.

## Quick start

Start Docker with Compose v2 installed, then run this command from the repository root.

```sh
docker compose up -d --build
```

Open [Soundstage](http://127.0.0.1:8080). On the first run, Docker pulls the images and builds the app. The server creates the MySQL tables and adds any missing seats.

1. Choose an available seat and confirm the hold. You have five minutes by default to pay or cancel. An expired hold releases the seat automatically.
2. Complete the simulated payment. The order shows as paid immediately. Your ticket appears once the Kafka consumer processes the payment event.
3. Refresh the page and open **My orders** to find the ticket again. The anonymous session token lives in the browser's `localStorage`. Clearing site data or switching browsers loses access to that session.

To see the waiting room, run `QUEUE_MAX_ACTIVE=1 HOLD_SECONDS=20 docker compose up -d`. Open the app in a regular window and then in a private window. The first session can select a seat while the second sees its queue position. Once the first session pays or its admission lease expires, the next person enters automatically.

Use `docker compose logs -f app` to follow server logs and `docker compose down` to stop the demo. MySQL stores orders in a named volume that survives a normal shutdown.

## How booking works

### Adaptive admission

All API instances use the same [Redis Lua script](internal/queue/poll.lua). A sorted set keeps visitors in arrival order. A token bucket controls how quickly they enter, with a separate cap on active sessions. The refill rate drops as queue depth or the exponentially weighted moving average of reservation latency rises.

Visitors lose their place after 45 seconds without a heartbeat. While choosing a seat, the browser renews a 20-second admission lease every five seconds. You can still pay for or cancel a held seat after leaving the waiting room.

### Seat ownership

Redis briefly locks each seat during a reservation attempt. Only the request with the matching random identifier can release the lock. MySQL makes the final decision inside a transaction.

```sql
UPDATE seats SET order_id = ? WHERE id = ? AND order_id IS NULL;
```

Exactly one row must change for the reservation to succeed. Even if the Redis lock expires early, a second order cannot claim the same seat. If Redis goes offline, new admissions and holds stop. Existing holds can still be paid for or cancelled.

### Order lifecycle and ticket recovery

A `held` order can become `paid`, `cancelled`, or `expired`. Payment, cancellation, and expiration all lock the same order row before checking the database clock. Cancellation and expiration release the seat only if the order still owns it. The expiration worker scans once per second and resumes after a restart. Retrying payment leaves a single payment event.

MySQL commits the order, inventory changes, and outbox event together. The relay publishes events to Kafka. The consumer verifies each event, deduplicates it by order ID and version, and updates the ticket record before committing the Kafka offset. Older events cannot undo a newer state. During an outage, paid seats stay sold and ticket issuance resumes when Kafka recovers. See [Event delivery and recovery](internal/events/README.md) for diagnostics and recovery steps.

## HTTP API

Use the `token` from `POST /api/session` in the `Authorization: Bearer <token>` header for queue and order requests. Timestamps include a time zone. Prices are whole amounts in CNY.

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/session` | Create an anonymous session. |
| GET | `/api/event` | Get event details, price, and seat availability. |
| GET | `/api/queue` | Join or renew admission. Returns `admitted`, `position`, `depth`, and `retryMs`. |
| POST | `/api/orders` | Hold a seat with `{"seatId":"A1"}`. Reuse the same `Idempotency-Key` header when retrying a request. |
| GET | `/api/orders` | List this session's orders, newest first. `ticketReady` indicates whether the ticket is available. |
| POST | `/api/orders/{id}/pay` | Simulate payment. |
| POST | `/api/orders/{id}/cancel` | Cancel a hold. |
| GET | `/api/health` | Check MySQL and Redis. The server can accept orders during a Kafka outage. |

The API returns 400 for invalid input, 401 for an invalid session, 403 when admission is required, 404 for missing orders or orders owned by another session, 409 for a seat or order conflict, and 503 when a required service is unavailable.

## Verification

With Node.js 24, Docker, and Compose v2 available, run the following commands from the repository root.

```sh
npm --prefix web ci
(cd web && npx playwright install chromium)
node scripts/verify.mjs
```

If Chrome is already installed, skip the Chromium installation and run `CHROME_CHANNEL=chrome node scripts/verify.mjs`. For a standalone Compose executable, set `COMPOSE_BIN` to its path.

The script creates an isolated Compose project with a temporary database volume and a dynamically assigned port. It cleans up the project when the run finishes.

- Go integration tests run with the race detector. The concurrency tests send 64 requests for one seat and repeat the test with every request bypassing the Redis lock.
- The frontend build runs component tests and checks TypeScript.
- The recovery test stops Kafka, books and pays for a seat, restarts the API, and brings Kafka back. It checks that the ticket appears and compares the full seat map before and after recovery.
- Two independent browser sessions exercise queueing, cancellation, session recovery, payment, ticket delivery, and hold expiration.

## Load test results

One local API instance sustained 100,000 live polling sessions while creating 63,000 distinct reservations in 30.014 seconds. That is **2,099 successful reservations/s** with **26.46 ms P95** excluding queue time. In a separate payment race, 63,360 attempts produced exactly 96 paid orders for 96 seats. After a Kafka outage and an API crash, both final runs verified all 1,000 orders and 2,000 events within 13 seconds of starting Kafka.

The throughput test used expanded inventory and a higher admission cap. The demo still starts with 96 seats and admits up to 100 active sessions. See the [load test report](benchmarks/README.md) for the workload, limitations, raw measurements and reproduction steps.

## Local development

To run outside Docker, use Go 1.25.5 or later, Node.js 24, MySQL 8.0.19 or later, Redis 7 or later, and Kafka. Create a dedicated database and make sure the Kafka broker advertises an address reachable from your machine. The default Compose project exposes only the application port on the host.

```sh
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket'
export REDIS_ADDR='127.0.0.1:6379'
export KAFKA_ADDR='127.0.0.1:9092'
npm --prefix web ci
npm --prefix web run build
go run ./cmd/server
```

In a second terminal, run `npm --prefix web run dev` for live frontend updates. Vite proxies API requests to `127.0.0.1:8080`.

| Setting | Default | Meaning |
|---|---|---|
| `HTTP_ADDR` | `127.0.0.1:8080` | Listen address when running Go directly |
| `WEB_DIST` | `web/dist` | Static files served by Go |
| `APP_PORT` | `8080` | Host port in Compose |
| `HOLD_SECONDS` | `300` | Seat hold duration in seconds |
| `QUEUE_MAX_ACTIVE` | `100` | Maximum active admission leases |
| `QUEUE_RATE` | `20` | Base admissions per second before throttling |

### Run tests directly

Use an empty test database with permission to create tables and temporary tables. Point `REDIS_ADDR` and `KAFKA_ADDR` at dedicated test services. The tests use Redis databases 0, 13, and 14 and create temporary Kafka topics. The relay scans the entire test outbox, so run Go packages serially when they share a database. Go skips integration tests when required environment variables are missing.

```sh
go vet ./...
npm --prefix web test
TEST_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket_test?parseTime=true' \
  go test -race -count=1 -p 1 -v ./...
```

### Deployment scope

The demo uses single-node services and development credentials. Compose binds the app to the loopback interface. Production deployment would require user authentication, a payment provider, refund reconciliation, secret management, encrypted connections, and high availability.
