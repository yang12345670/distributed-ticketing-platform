# Reservation load protocol

This page records the earlier single-instance workloads. See the [three-replica test](../scale/README.md) for 200,000 sessions and the `-min-rps 5000` throughput gate.

The driver sends HTTP requests to one local API replica, using a fresh signed browser session and idempotency key per attempt. Every buyer must receive real queue admission. It never writes orders, marks seats held, sends Kafka messages or edits Redis directly. It adds synthetic seats before the timed interval in fresh mode only. The app still seeds the same 96-seat concert by default.

## Reproduce

Use Go 1.25.5 or newer, a dedicated MySQL 8.0.19+ instance, Redis, and a single Kafka broker. The following example assumes a database named `mixed_load` on local port 13326 and a local development account with full access to that empty database. Replace the credentials with your test credentials. Use a separate empty database ending in `_load`, a new Kafka topic and an empty Redis instance for **each run**. Never use the demo or a customer database. The driver leaves the data in place for inspection.

In a separate terminal start an ephemeral Redis instance on an unused loopback port.

```sh
redis-server --bind 127.0.0.1 --port 16410 --save '' --appendonly no
```

Use the [benchmark profile](../../docs/request-limits.md#local-load-tests) only for isolated loopback clients that simulate many users from one address. Keep the standard profile for public traffic.

From the repository root, build the binaries, select the isolated services, and launch the server. Export the same environment in the client terminal. Ensure the advertised Kafka address is reachable. Let the app initialize and join its consumer group before sending traffic.

```sh
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/resload ./cmd/resload
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:13326)/mixed_load'
export REDIS_ADDR=127.0.0.1:16410 KAFKA_ADDR=127.0.0.1:19106
export KAFKA_TOPIC=benchmark.mixed HTTP_ADDR=127.0.0.1:18190
export RATE_LIMIT_PROFILE=benchmark
export QUEUE_MAX_ACTIVE=65000 QUEUE_RATE=6000 HOLD_SECONDS=300
bin/server
```

In the client terminal, with the same variables exported, run the mixed test.

```sh
bin/resload -population 100000 -max-active 65000 -mode fresh -rate 2100 -seconds 30 > mixed.json
```

For each standalone run, start a new stack as described above. Change the server settings to `QUEUE_MAX_ACTIVE=160000 QUEUE_RATE=5000` and run one command from this list.

```sh
bin/resload -mode fresh -rate 2100 -seconds 30 > distinct.json
bin/resload -mode fresh -rate 2100 -seconds 60 > sustained.json
bin/resload -mode hot   -rate 2100 -seconds 30 > hot.json
bin/resload -mode race  -rate 2112 -seconds 30 > paid-races.json
```

The extra capacity admits the scheduled clients without queuing for longer than the one-second lead time. It does not bypass the admission check. The default demo cap of 100 and rate of 20 are intended for the small show. The separate [waiting room test](../../cmd/roomload/README.md) uses those defaults.

## Workload and pass criteria

- **Fresh** assigns a different real MySQL row to every buyer, from AAA1 through ZZZ9 as needed. The three-letter row IDs fit the four-character schema. At 2,100 scheduled arrivals/s for 30 s this adds 63,000 seats. Every reservation must succeed. This is the throughput test.
- **Mixed** uses the same fresh inventory and a population of 100,000 distinct signed sessions. After a 20 s ramp, 65,000 sessions are admitted and 35,000 continue waiting. The client chooses 63,000 admitted buyers and schedules one reservation apiece starting one second later. All 100,000 clients keep renewing at the server's suggested interval for 35 seconds, including those already holding seats. This synthetic overlap keeps pressure on Redis. A full browser normally stops polling the queue during checkout. The client checks occupancy every second and rejects expired or missing sessions, reentries and HTTP failures.
- **Hot** cycles over 96 seats. Only 96 holds may succeed. A 409 is an expected conflict. These responses do not count toward successful reservation throughput.
- **Race** schedules 64 independent sessions for the same seat at each instant, rotating across 96 seats. At 2,112 attempts/s this creates 33 bursts per second. All winners immediately attempt simulated payment. Every seat must have exactly one paid owner. Payment time is outside the reservation latency sample.
- **Latency** uses nearest-rank percentiles of elapsed wall time at the HTTP client for `POST /api/orders`, including the admission check, network, Redis, transaction, outbox append, response body and decoding. Session creation and waiting-room time are excluded. Arrivals are scheduled independently of completion. `ScheduleP95ms` includes client dispatch delay. Both P95 values must stay below 100 ms. The rate denominator runs from the first scheduled arrival through the last completed worker. One-second buckets exclude any completions spilling past the scheduled window.
- **Integrity** compares HTTP receipts to MySQL orders and seat ownership by ID, seat and owner. It checks for duplicates, incorrect state, missing orders, unmatched projection or inbox versions, unexpected conflicts, missing payments, and pending events. `PendingAtEnd` is measured at the first SQL check after summarizing responses. `DrainSeconds` includes client statistics work and polling at 250 ms intervals. A separate [fault injection test](../recovery/README.md) measures recovery from a stopped broker.

The driver exits nonzero on failure. Read `CreatedRPS` for new holds and `CompletedRPS` for all expected responses including 409s. The mixed test uses 128 HTTP workers for polling and a separate pool capped at 512 connections for orders. Neither test measures persistent open sockets, page rendering, or public network round trips.

## Baseline

The baseline binary used commit `7ff5d6b` with only the server's seat ID pattern extended to permit the synthetic three-letter rows. To reproduce it, use the current driver against that version with the current `seatPattern` from [api.go](../../cmd/server/api.go). All other request handling, Redis, MySQL, and Kafka code came from the baseline commit. The 96-seat contention trials require no inventory expansion.
