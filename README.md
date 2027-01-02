# Soundstage | Distributed Ticketing Platform

Soundstage is a concert booking demo built with Go, React, and TypeScript. The demo features **Tidal Echoes** at the Grand Theater in Shanghai's Coastal Arts Center. The venue has 96 seats, each priced at CNY 380. You can buy multiple tickets in one browser session and hold one seat at a time.

**Payments are simulated.** Soundstage never collects card details or charges money.

[System architecture](#system-architecture) · [Ticket reservation sequence](#ticket-reservation-sequence) · [Cluster and monitoring](#cluster-and-monitoring) · [Load test results](#load-test-results) · [Before and after optimization](#before-and-after-optimization)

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

## Cluster and monitoring

For a separate local deployment with three Go replicas, Nginx, Prometheus and Grafana, use Docker Compose v2.24.4 or later.

```sh
export APP_PORT=18080
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml -f compose.monitoring.yaml up -d --build --wait
```

Open the [cluster](http://127.0.0.1:18080) and [Grafana dashboard](http://127.0.0.1:3000/d/soundstage/soundstage). Reserve a seat to see the request rate and latency change. The dashboard also tracks active leases, waiting users, overdue holds, event backlog and database connections. [Prometheus](http://127.0.0.1:9090/targets) scrapes each replica every five seconds. The gateway blocks `/metrics`. See the [dashboard preview](monitoring/README.md#dashboard-preview) for an example.

All published ports bind to loopback. The cluster uses its own inventory. See [routing and failover](deploy/README.md) and the [monitoring guide](monitoring/README.md) for configuration and validation. Stop this deployment with the same Compose command, replacing `up -d --build --wait` with `down`.

## System architecture

The [default demo](compose.yaml) runs a single [Go server](cmd/server/main.go), Redis, MySQL and Kafka. In the [cluster](compose.cluster.yaml), Nginx distributes traffic across three interchangeable Go processes. Each serves the React frontend and API and runs expiration, outbox and Kafka workers. All replicas share the signing key and booking state.

[![Nginx routes requests to three Go replicas. Redis manages admission, MySQL owns inventory and Kafka carries order events. Prometheus scrapes the replicas and Grafana displays their metrics.](docs/diagrams/system-architecture.svg)](docs/diagrams/system-architecture.svg)

The solid arrows trace booking requests. Redis controls admission and limits contention for a seat. **MySQL decides who owns the seat** and commits each order change with its outbox event. The blue dashed arrows trace delivery through Kafka. The dotted lines show optional monitoring. If Kafka is down, the paid seat stays sold while the event waits in MySQL.

## Ticket reservation sequence

This example follows a new buyer from the waiting room to a ready ticket. The [browser](web/src/useTicketing.ts) checks for an existing hold before joining the queue. A buyer returning to an open checkout can pay or cancel without waiting again.

[![Ticket reservation sequence. The buyer joins the queue, claims a seat, pays and polls for the ticket. Missing admission returns 403. A competing seat claim can return 409. Cancellation or expiry releases the seat.](docs/diagrams/ticket-reservation.svg)](docs/diagrams/ticket-reservation.svg)

**Payment and ticket delivery finish at different times.** The API can return `paid` as soon as MySQL commits the payment. The browser polls `GET /api/orders` until the consumer has recorded a matching paid order and the API returns `ticketReady: true`.

## How booking works

### Adaptive admission

All API instances use the same [Redis Lua script](internal/queue/poll.lua). A sorted set keeps visitors in arrival order. A token bucket controls how quickly they enter, with a separate cap on active sessions. The refill rate drops as queue depth or the exponentially weighted moving average of reservation latency rises.

Visitors lose their place after 45 seconds without a heartbeat. The browser follows `retryMs`. It renews a 20-second admission lease every five seconds in small rooms and up to every 12 seconds at high occupancy. In a full room, visitors far back in the queue also poll less often. The front of the queue keeps a one-to-four-second interval. You can still pay for or cancel a held seat after leaving the waiting room.

### Seat ownership

Redis briefly locks each seat during a reservation attempt. Only the request with the matching random identifier can release the lock. MySQL makes the final decision inside a transaction.

```sql
UPDATE seats SET order_id = ? WHERE id = ? AND order_id IS NULL;
```

The single-request path requires exactly one changed row. In the cluster, a replica groups up to 32 claims over six milliseconds and runs a conditional join update. Every order must acquire its own seat. A collision rolls back the batch before each request retries separately. Even if the Redis lock expires early, a second order cannot claim the same seat. If Redis goes offline, new admissions and holds stop. Existing holds can still be paid for or cancelled.

### Order lifecycle and ticket recovery

A `held` order can become `paid`, `cancelled`, or `expired`. Payment, cancellation, and expiration all lock the same order row before checking the database clock. Cancellation and expiration release the seat only if the order still owns it. Each [expiration worker](internal/booking/expire.go) locks up to 128 due orders with `FOR UPDATE SKIP LOCKED`. It releases seats, updates orders and appends events in one transaction. It drains full batches immediately and waits 100 ms after a short or empty batch. Retrying payment leaves a single payment event.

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
node scripts/verify-cluster.mjs
node monitoring/verify.mjs --offline
```

If Chrome is already installed, skip the Chromium installation and run `CHROME_CHANNEL=chrome node scripts/verify.mjs`. For a standalone Compose executable, set `COMPOSE_BIN` to its path.

The first two scripts each create and remove an isolated Compose project with a temporary database volume and a dynamically assigned port. The last command validates the dashboard definition. With the monitoring stack running, use `node monitoring/verify.mjs` to check the live replicas and run the panel queries.

- Go integration tests run with the race detector. The concurrency tests send 64 requests for one seat and repeat the test with every request bypassing the Redis lock.
- The frontend build runs component tests and checks TypeScript.
- The recovery test stops Kafka, books and pays for a seat, restarts the API, and brings Kafka back. It checks that the ticket appears and compares the full seat map before and after recovery.
- Two independent browser sessions exercise queueing, cancellation, session recovery, payment, ticket delivery, and hold expiration.
- The [cluster test](scripts/verify-cluster.mjs) races 64 buyers for a single seat, kills the replica that handled the winner and checks idempotent replay, payment and ticket delivery on the survivors. After restart it reconciles all three replicas against MySQL.

## Load test results

**200,000 concurrent sessions and 5,196.62 successful reservations/s** in the same test. The [first run](benchmarks/scale/after.json) and [repeat](benchmarks/scale/repeat.json) each created **156,000 distinct holds**. All 36 Redis samples per run showed 160,000 admitted users and 40,000 waiting. Every reservation matched its order, seat and event projection.

| Measurement | Goal | First run | Repeat |
|---|---:|---:|---:|
| Live signed sessions | 200,000 | 200,000 | 200,000 |
| Average successful holds/s | ≥ 5,000 | 5,196.62 | 5,190.00 |
| Lowest one-second completion count | — | 5,095 | 4,673 |
| Reservation HTTP P95 | < 100 ms | 31.509 ms | 76.213 ms |
| Reservation HTTP P99 | — | 41.018 ms | 203.780 ms |
| Errors / duplicate claims / mismatches | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

These were two 30-second runs on one Apple M4 host. The driver used pooled HTTP connections, one signed session per virtual user and an isolated inventory with extra seats. TPS counts new committed holds. Reservation latency excludes queue wait, payment and ticket delivery. It does not establish capacity for 200,000 open sockets or a sustained production workload.

### Before and after optimization

The [baseline](benchmarks/scale/before.json) and the cluster both received 5,200 scheduled reservation attempts/s. The original single server lost leases under load. The new configuration combines three Go replicas behind Nginx, adaptive polling and small MySQL transactions that group concurrent holds. Successful throughput rose **18.7%** and HTTP P95 fell **96.5%**.

![Successful holds rose from 4,378 to 5,197 per second. Reservation P95 fell from 890.298 to 31.509 ms, with no errors or queue re-entries.](benchmarks/charts/scale-comparison.svg)

In a separate **single-replica** test, 15,600 unpaid holds expired. Batched expiration released every seat in **3.052 seconds** from the first deadline, down from 155.902 seconds. The observed release rate rose from 100.06 to 5,111.83 seats/s. Both tests reconciled all 31,200 event receipts.

![Observed seat releases rose from 100.06 to 5,111.83 per second. The last seat was free within 56.5 ms of the final deadline.](benchmarks/charts/expiry-comparison.svg)

The [failover test](benchmarks/scale/cluster.json) had 64 buyers compete for one seat. After the winning replica was killed, the two survivors returned the original order, accepted payment and issued exactly one ticket. The ticket was visible 1.435 seconds after the kill command began.

See the [test protocol, intermediate result and raw data](benchmarks/scale/README.md). Run `node scripts/verify-scale.mjs` to check the numbers or `node scripts/benchmark-charts.mjs` to regenerate the charts.

### Earlier single-instance tests

These measurements come from the earlier 100,000-session milestone.

One API instance handled **100,000 live polling sessions** while completing **2,099 successful reservations/s** at **26.46 ms P95**. All 63,000 reservation requests succeeded in the [combined run](benchmarks/reservations/mixed.json). The slowest one-second interval still completed 2,055 reservations.

| Workload | Target | Measured result |
|---|---|---|
| [Waiting room](cmd/roomload/result-after.json) | 100,000 concurrent sessions | All 100,000 live at every check for 60 s, 24,986 polls/s, zero errors |
| [Combined polling and reservations](benchmarks/reservations/mixed.json) | ≥ 2,000 reservations/s and P95 < 100 ms | 63,000 holds in 30.014 s, P95 26.46 ms, P99 33.26 ms |
| [Reservations only](benchmarks/reservations/sustained.json) | ≥ 2,000 reservations/s for 60 s | 126,000 holds, at least 2,097 in every second, P95 1.584 ms |
| [Payment race](benchmarks/reservations/paid-races.json) | Zero oversold seats | 63,360 attempts, 96 paid orders for 96 seats, 63,264 expected conflicts |
| [Kafka outage and API crash](benchmarks/recovery/README.md) | Recovery within 30 s and zero inventory discrepancies | Full verification in 12.854 s and 12.222 s from Kafka restart. All 96 seats, 1,000 orders and 2,000 events matched in both runs. |

Reservation latency covers `POST /api/orders` from HTTP dispatch through response decoding. It includes the admission check and MySQL commit, and excludes time in the waiting room, payment and ticket delivery. Only successful new holds count toward reservation throughput.

#### Earlier database and event optimizations

Both builds completed **63,000 reservations** in the standalone test at 2,100 requests/s for 30 seconds. Each buyer requested a different seat. With batching and database changes, **P95 latency fell 35.15%**, from 2.367 ms to 1.535 ms.

![Reservation latency before and after optimization. Median latency fell from 1.605 to 0.675 ms, P95 from 2.367 to 1.535 ms, and P99 from 5.645 to 3.482 ms.](benchmarks/charts/reservation-latency.svg)

The Kafka relay and consumer now process up to 256 events per batch. The first database check after the optimized run found **zero pending events**, down from 33,200. The test confirmed the backlog was clear after 0.024 seconds, down from 20.415 seconds.

![Pending outbox events at the first check fell from 33,200 to zero. The time to observe zero pending events fell from 20.415 seconds to 0.024 seconds.](benchmarks/charts/event-delivery.svg)

<details>
<summary>Exact measurements, source data and implementation changes</summary>

The baseline used commit `7ff5d6b` with only the seat ID validator extended for the larger inventory.

| Metric | [Before](benchmarks/reservations/baseline.json) | [After batching and database changes](benchmarks/reservations/distinct.json) | Change |
|---|---:|---:|---:|
| Successful reservations | 63,000 | 63,000 | Unchanged |
| Median reservation latency | 1.605 ms | 0.675 ms | 57.94% lower |
| P95 reservation latency | 2.367 ms | 1.535 ms | 35.15% lower |
| P99 reservation latency | 5.645 ms | 3.482 ms | 38.32% lower |
| Pending outbox events at first check | 33,200 | 0 | 33,200 fewer |
| Time after load ended to observe zero pending events | 20.415 s | 0.024 s | 20.39 s shorter |

New reservations skip a redundant database lookup, and MySQL still enforces idempotency. The consumer locks outbox rows in primary-key order. The booking service retries a transaction only after MySQL confirms a deadlock rollback.

</details>

#### Queue tuning under combined load

The Redis script now skips redundant work when the waiting room is full. The [before](benchmarks/reservations/mixed-before-queue-tuning.json) and [after](benchmarks/reservations/mixed.json) runs each kept 100,000 sessions live while creating 63,000 reservations. At P95, the client sent scheduled polls 250 ms late, down from 642 ms. Separately, P99 reservation latency fell 34.49%.

![With 100,000 live sessions, P95 client poll dispatch delay fell from 642.420 to 249.922 ms and P99 reservation latency fell from 50.772 to 33.260 ms.](benchmarks/charts/queue-tuning.svg)

#### Earlier test conditions

The load generator and services shared one Apple M4 host with 16 GiB RAM. Clients used signed sessions over pooled loopback HTTP connections. The combined test added 63,000 seats to an isolated database and admitted 65,000 sessions while 35,000 waited. The demo defaults remain 96 seats and 100 active admissions. These short local runs exclude public network latency and multi-node failover.

See the [full benchmark report](benchmarks/README.md) for test settings, limitations, raw measurements and reproduction steps. Run `node scripts/benchmark-charts.mjs` to regenerate the charts from the recorded JSON files.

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
| `MYSQL_POOL_SIZE` | `40` | Connections per server, 12 by default in the cluster |
| `RESERVATION_BATCH_MS` | `0` | Reservation grouping window, 0 to disable or 1–20 ms, cluster default 6 |
| `METRICS_ENABLED` | Off | Set to `1` for per-replica metrics, enabled by the cluster overlay |

### Run tests directly

Use an empty test database with permission to create tables and temporary tables. Point `REDIS_ADDR` and `KAFKA_ADDR` at dedicated test services. The tests use Redis databases 0, 13, and 14 and create temporary Kafka topics. The relay scans the entire test outbox, so run Go packages serially when they share a database. Go skips integration tests when required environment variables are missing.

```sh
go vet ./...
npm --prefix web test
TEST_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket_test?parseTime=true' \
  go test -race -count=1 -p 1 -v ./...
```

### Deployment scope

Each deployment uses one MySQL server, Redis server and Kafka broker with development credentials. The cluster also has one gateway. Compose binds the app to the loopback interface. Production deployment would require user authentication, a payment provider, refund reconciliation, secret management, encrypted connections, and high availability.
