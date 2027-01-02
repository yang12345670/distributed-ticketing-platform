# Abandoned hold load test

This driver creates a wave of real reservations, leaves every hold unpaid and observes the entire expiration cycle. It uses [resload](../../benchmarks/reservations/README.md) to seed extra seats and send signed requests through admission. Only the application changes orders, releases seats or publishes events. The observer reads MySQL, including its own clock, throughout the run.

## Run locally

Use a dedicated MySQL instance with a fresh empty database whose name ends in `_load`, an empty Redis instance and a fresh Kafka topic for each run. Follow the [reservation setup](../../benchmarks/reservations/README.md#reproduce) and substitute the settings below. Replace the example credentials with those of the isolated test database.

From the repository root, build all three programs.

```sh
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/resload ./cmd/resload
go build -o bin/expiryload ./cmd/expiryload
```

Use the [benchmark profile](../../docs/request-limits.md#local-load-tests) only for isolated loopback clients that simulate many users from one address. Keep the standard profile for public traffic.

In the server terminal, point the application at the dedicated services. The 12-second hold compresses the wait before expiration. The demo still uses a five-minute hold.

```sh
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:13326)/expiry_load'
export REDIS_ADDR=127.0.0.1:16410 KAFKA_ADDR=127.0.0.1:19106
export KAFKA_TOPIC=benchmark.expiry HTTP_ADDR=127.0.0.1:18190
export RATE_LIMIT_PROFILE=benchmark
export QUEUE_MAX_ACTIVE=50000 QUEUE_RATE=15000 HOLD_SECONDS=12
export RESERVATION_BATCH_MS=6
bin/server
```

After the worker joins Kafka, use the same database in a second terminal.

```sh
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:13326)/expiry_load'
bin/expiryload -resload bin/resload -port 18190 -rate 5200 -seconds 3 \
  -hold 12s -timeout 210s -poll 50ms > expiry.json
```

To compare implementations, use the same current drivers with the server at commit `0594580` and the revised server. Use identical service settings, hardware and replica counts, and separate clean databases, Kafka topics and Redis instances. The tool leaves all data available for inspection.

## Interpreting the report

- `ReservationRun` records the setup result. All 15,600 holds must match their HTTP receipts, use the configured duration and reach their first projection before any deadline. A slow reservation run can still serve as a valid expiration workload. Check `ReservationRun.MeetsTarget` separately for reservation performance.
- `FirstDeadlineToReleaseSeconds` measures from the earliest expiration deadline to the first observation that all deadlines have passed, no overdue holds remain and no seat points to an order. `ObservedReleasesPerSecond` divides total holds by this duration. This includes the spread of deadlines across the wave and polling overhead. It measures throughput under the offered load. Peak worker capacity may be higher.
- `LastDeadlineToReleaseMS` measures how long inventory remained occupied beyond the final deadline, including observation delay. `PeakOverdue` and `MaxObservedOverdueMS` are sampled maxima of the overdue count and oldest overdue age. Short spikes between observations can be missed.
- `DeadlineToInboxP95MS` is the nearest-rank P95 from each order's deadline to the timestamp of its version 2 inbox insert. This includes event delivery. It differs from the seat release time. `FirstDeadlineToDeliverySeconds` ends when an outbox check finds no pending events, with checks every 100 ms after inventory is free.
- The default 210-second budget starts at the first deadline and covers release and event delivery. `Valid` requires every order to be expired at version 2, all seats free, two matching event versions and inbox receipts per order, and matching order projections. A failed check exits nonzero. The test checks availability in MySQL without attempting another purchase.
