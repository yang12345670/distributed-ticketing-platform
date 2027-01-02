# 200,000 sessions and 5,000 reservations per second

Two consecutive tests passed the **5,000 successful holds/s average** and **100 ms P95** thresholds. Both maintained 200,000 live signed sessions at all 36 checks. The repeat fell below 5,000 during one second. Its P99 reached 203.780 ms, so the results show variation even on this one host.

| Metric | [Single server](before.json) | [Three replicas](after.json) | [Repeat](repeat.json) |
|---|---:|---:|---:|
| Lowest live population at a check | 190,289 | 200,000 | 200,000 |
| Extra FIFO entries | 73,118 | 0 | 0 |
| Steady queue polls | 589,700 | 635,778 | 503,949 |
| P95 queue poll dispatch delay | 15,377 ms | 318 ms | 4,787 ms |
| New holds out of 156,000 attempts | 131,352 | 156,000 | 156,000 |
| Reservation errors | 24,648 | 0 | 0 |
| Successful holds/s | 4,377.90 | 5,196.62 | 5,190.00 |
| Elapsed seconds | 30.003 | 30.020 | 30.058 |
| Lowest one-second completion count | 0 | 5,095 | 4,673 |
| HTTP P50 | 93.343 ms | 16.784 ms | 33.962 ms |
| HTTP P95, all attempts | 890.298 ms | 31.509 ms | 76.213 ms |
| HTTP P95, successes | 903.201 ms | 31.509 ms | 76.213 ms |
| Scheduled P95 | 890.529 ms | 32.013 ms | 77.191 ms |
| HTTP P99 | 939.685 ms | 41.018 ms | 203.780 ms |
| Duplicate claims / inventory mismatches | 0 / 0 | 0 / 0 | 0 / 0 |
| Pending events at first audit | 0 | 0 | 0 |

![Single server and three replicas under the same offered reservation load](../charts/scale-comparison.svg)

## What changed

- **Admission.** When the room is full, Redis can skip a repeated sweep during the same millisecond for a live renewal. The script still checks capacity so a departure opens a slot. The server spaces renewals between 5 and 12 seconds within a 20-second lease. Distant waiters back off while the front stays responsive. Each replica samples reservation latency at most once every 5 ms. Queue positions may refresh less often for users far back in line.
- **Reservations.** Nginx reuses upstream connections across three Go replicas. Each replica limits its MySQL pool to 12 connections and groups up to 32 holds over a six-millisecond window. A seat collision or duplicate key rolls back the group before individual retries. The database still enforces unique ownership and records the outbox entry in the same commit.
- **Delivery.** The [replica metrics](replicas.json) come from the final private scrape of each API process. The successful `POST /api/orders` counters sum to exactly 156,000 per run. These requests used distinct keys. MySQL confirmed the same number of new orders, occupied seats and outbox events, with matching inbox receipts and current projections.

One [intermediate run](intermediate.json) with the earlier 10-second maximum polling interval and Lua lock acquisition reached 5,145.67 successful holds/s. It failed the latency check at 203.769 ms P95. A Docker build overlapped the end of that run. Subsequent tests used the longer interval and Redis `SET NX` with a five-second expiry for the seat guard. No build ran during the two final samples. The tests do not isolate scheduling noise from application changes.

## Abandoned holds

Each run used one Go process and a separate wave of 15,600 unpaid orders with 12-second holds. The observer queried MySQL every 50 ms around expiry. The baseline created every hold before the first deadline but missed the setup latency goal. The release comparison starts at the first deadline and includes the spread of deadlines. It measures the observed release rate under this wave.

| Measurement | [Before](expiry-before.json) | [After](expiry-after.json) |
|---|---:|---:|
| First deadline to release of all seats | 155.902 s | 3.052 s |
| Observed releases/s | 100.06 | 5,111.83 |
| Time beyond final deadline until all seats free | 152,460.9 ms | 56.5 ms |
| P95 from deadline to expiry inbox receipt | 145,521.048 ms | 127.249 ms |
| Expired orders / occupied seats | 15,600 / 0 | 15,600 / 0 |
| Events / inbox receipts | 31,200 / 31,200 | 31,200 / 31,200 |
| Pending at release / after drain | 6 / 0 | 408 / 0 |

![Time to release all 15,600 seats fell from 155.902 to 3.052 seconds](../charts/expiry-comparison.svg)

The worker replaces a once-per-second scan capped at 100 orders with transactions of up to 128 orders. It skips locked rows, verifies ownership and commits the expiration, seat release and events together. After a full batch it immediately checks for more due orders. The final test reached zero outstanding events 3.152 seconds after the first deadline.

## Replica failure

The [isolated Docker test](cluster.json) sent 64 buyers to seat A1. Replica 2 created the only hold. The test killed it, retried the same reservation on replica 3 and paid on replica 1. Payment took 1.161 seconds from the start of the kill command. Ticket visibility took 1.435 seconds. On restart all replicas returned the same ticket. MySQL held one paid order, two events, two receipts and one paid projection. See the [failure protocol](../../deploy/README.md#verify-a-reservation-across-replicas). This tests an application process failure with the shared data services available.

## Test conditions

The clients, Nginx 1.27.5, Go 1.25.5 processes, Redis 8.4.0, MySQL 8.0.44 and one Kafka 3.9.1 broker ran natively on the same Apple M4 host with 16 GiB RAM. MySQL reported a 2 GiB InnoDB buffer pool, a 1 GiB redo log, binary logging, `sync_binlog=1` and `innodb_flush_log_at_trx_commit=1`. The disposable Redis instance used no persistence. All HTTP traffic used loopback with pooled connections. The failover and dashboard tests ran separately in Docker.

- The [client](../../cmd/resload/main.go) adds 156,000 synthetic seat IDs to the 96 demo seats in an isolated database. It creates 200,000 distinct signed sessions, ramps up queue entry over 20 seconds and maintains the population for 35 seconds. Buyers come from that same population. All users keep polling, even after a successful hold. A browser normally stops queue polling during checkout.
- The driver follows the server's `retryMs` with 128 polling workers. It validates each user and samples Redis once per second. The [atomic audit](../../internal/roomload/room.go) checks live leases and heartbeats, stored counts and the FIFO sequence. Extra joins can indicate a lapse even when total occupancy has recovered.
- Starting one second into the full-population window, the driver schedules 5,200 requests/s for 30 seconds using up to 512 reservation connections. Each buyer attempts one distinct seat with a unique key. The throughput figure divides successful new holds by elapsed time through the final response. One-second buckets omit completions after the last bucket. No conflicts count toward fresh inventory throughput.
- HTTP P95 covers dispatch through response decoding for all attempts. Scheduled P95 also includes driver delay. Both must be under 100 ms. Success requires every request to create an order, an average of at least 5,000 successful holds/s, live queue checks, consistent seat ownership, matching receipts and projections, and a drained outbox.
- The baseline used a single API process at `0594580` and its original driver. The old driver had a 2,000 TPS threshold and did not break down errors by HTTP status. It failed even that run's correctness and latency checks. The current driver adds status totals, accepts the server's longer polling delays and takes a configurable minimum throughput. Both runs used identical scheduled demand and admission limits.
- The comparison combines code, topology, polling policy and runtime tuning. It cannot isolate the contribution of any one change. This is a short test of signed application sessions on pooled connections. It excludes 200,000 concurrent TCP sockets, WAN and TLS costs, browser rendering, payments, ticket delivery latency and long-term capacity.

## Reproduce the combined test

Use a new empty database ending in `_load` on a dedicated local MySQL instance, a new Kafka topic, and empty Redis for **each** run. Never use the demo database. Replace the example credentials and addresses with your test services. Run from the repository root. The [original protocol](../reservations/README.md) explains the inventory modes.

```sh
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/resload ./cmd/resload
redis-server --bind 127.0.0.1 --port 16446 --save '' --appendonly no
```

Use the [benchmark profile](../../docs/request-limits.md#local-load-tests) only for isolated loopback clients that simulate many users from one address. Keep the standard profile for public traffic.

In a second shell export the following settings. The API processes and driver must use the same database and Redis instance.

```sh
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:13326)/scale_load'
export REDIS_ADDR=127.0.0.1:16446 KAFKA_ADDR=127.0.0.1:19106
export KAFKA_TOPIC=benchmark.scale HOLD_SECONDS=300
export RATE_LIMIT_PROFILE=benchmark
export QUEUE_MAX_ACTIVE=160000 QUEUE_RATE=12000
export RESERVATION_BATCH_MS=6 MYSQL_POOL_SIZE=12 METRICS_ENABLED=1
```

Start the three replicas, then the [native Nginx gateway](../../deploy/nginx/native.conf). Use Bash for the following process loop. Keep the shell open until the benchmark finishes.

```sh
pids=()
for port in 18191 18192 18193; do
  HTTP_ADDR=127.0.0.1:$port GOMAXPROCS=3 GOGC=200 bin/server > "server-$port.log" 2>&1 &
  pids+=("$!")
done
prefix=$(mktemp -d)
config="$PWD/deploy/nginx/native.conf"
nginx -e stderr -p "$prefix/" -c "$config"
sleep 6
for port in 18191 18192 18193 18190; do
  curl -fsS "http://127.0.0.1:$port/api/health"
done
GOMAXPROCS=4 GOGC=175 bin/resload -port 18190 -mode fresh -population 200000 \
  -max-active 160000 -rate 5200 -min-rps 5000 -seconds 30 -drain 60s > result.json
for port in 18191 18192 18193; do
  curl -fsS "http://127.0.0.1:$port/metrics" > "$port.metrics"
done
nginx -e stderr -p "$prefix/" -c "$config" -s quit
kill -TERM "${pids[@]}"
```

Stop the temporary Redis process in its terminal. For the baseline, build the server and driver from `0594580`, start one server on `HTTP_ADDR=127.0.0.1:18190` with the same queue settings and use the default Go runtime and pool settings. Omit Nginx, metrics, batching and the newer `-min-rps` flag. Repeat with fresh storage. For the expiry comparison follow the [abandoned hold protocol](../../cmd/expiryload/README.md).

Run `node scripts/verify-scale.mjs` to cross-check the published reports and `node scripts/benchmark-charts.mjs` to regenerate the README charts.
