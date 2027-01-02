# Sustained reservations with 200,000 sessions

This test measures newly committed seat holds during a 30-minute sale. The same machine runs the client and the services. The driver maintains the waiting room throughout the sale, reuses seats only after their holds expire and checks the resulting database history. The [separate failover drill](../../deploy/ha/README.md) covers replicated data services and simulated checkout.

## Three-replica burst

The [first burst](burst.json) and [repeat](burst-repeat.json) repeat the [historical fresh-seat test](../scale/README.md) with 5,200 scheduled holds/s, 156,000 distinct buyers and seats, a 20-second queue entry ramp and 35 seconds of queue measurements. Each client used a signed session and followed every server-provided retry interval. All 36 snapshots per run contained 160,000 admitted users and 40,000 live waiters. Both tests used three native Go processes behind Nginx, 300-second holds, 12 MySQL connections per process, 9 ms reservation batches, 650 µs Redis pipelines and the loopback load profile.

The lease increased from 20 to 60 seconds, reducing polling to about 7,627 requests/s. Each user renewed at least once in the steady interval. This reduces work for the same live population at the cost of slower cleanup of abandoned admissions. The older tests had a smaller MySQL buffer pool and used a different reservation batch size. The newer bursts used the database settings listed below, with I/O capacity 1,000, maximum 4,000 and low water marks 25 and 40. The database collation was ASCII binary.

To reproduce, follow the [native gateway procedure](../scale/README.md) with `QUEUE_LEASE_SECONDS=60`, `RESERVATION_BATCH_MS=9`, `REDIS_BATCH_US=650`, `QUEUE_RATE=12000` and a fresh database for each run. Keep the 30-second client duration and 5,200 schedule. Verify both stored reports with `node scripts/verify-scale.mjs`.

## Recorded endurance profiles

| Client report | API path | Entry ramp | Admission lease | Redis window | SQL window | Timed sale |
|---|---|---:|---:|---:|---:|---:|
| [Gateway trial](gateway-trial.json) | Nginx and three Go replicas | 30 s | 60 s | 450 µs | 9 ms | 120 s |
| [Direct pilot](pilot.json) | One Go process | 30 s | 60 s | 500 µs | 11 ms | 150 s |
| [Before](before.json) | One Go process | 65 s | 120 s | 650 µs | 9 ms | 1,800 s |
| [After](after.json) | One Go process | 65 s | 120 s | 650 µs | 9 ms | 1,800 s |

Each run scheduled 5,100 requests per second against 124,800 additional seats. The gateway trial reached 5,045.06 holds/s with 408.877 ms HTTP P99. The direct pilot reached 5,099.56 holds/s with 147.821 ms HTTP P99. Both completed all requested holds and passed the final data checks. Both missed the latency objective.

One additional experiment used 8 KiB InnoDB pages, direct I/O and a 3 GiB buffer pool. After six minutes, enabling separate redo writer threads with spin waiting disabled increased transaction delays. Expiration fell behind seat reuse. The driver received HTTP 409 responses and the experiment was stopped. Its [partial client log](aborted.log) is excluded from the full runs.

The [comparison](../charts/endurance-comparison.svg) uses the first and last full runs. The first ran at 5,099.87 holds/s with 168.202 ms P99. The second completed run reached 5,099.97 holds/s with 141.721 ms P99. Every run used distinct databases and Kafka topics. Both completed runs met the throughput target in all 30 one-minute windows. Both missed the 100 ms latency target. Each had 16 minutes with HTTP P99 at or above 100 ms. Their reports show `Valid: true` for data integrity and `MeetsTarget: false` for the combined gate. Several application and storage settings changed, so the measurements do not isolate the contribution of any single change. The [previous 30-second cluster tests](../scale/README.md) used fresh seats and no expiry wave during the sale. Their latency measurements are a separate reference.

## What the client measures

1. Obtain 200,000 distinct signed sessions through HTTP. Stagger queue entry. Maintain 160,000 active leases and 40,000 live FIFO positions. All users continue following the server's polling instructions throughout the measured interval. The client shares connections across virtual users.
2. Take a Redis snapshot every second, including the few seconds around the sale. Check active leases and waiting heartbeats against the Redis clock in the same script. A FIFO sequence over 200,000 reveals a re-entry even between checks. Every user must complete a renewal during the steady interval.
3. Send scheduled `POST /api/orders` calls with a fresh idempotency key per attempt. One TPS is one successful HTTP response for a newly committed order, subsequently checked against MySQL. Queue calls, duplicate responses, expiry writes and Kafka messages never count as TPS. Each signed buyer returns about every 31 seconds and each seat about every 24 seconds. Only the normal background worker can release the eight-second holds.
4. Measure HTTP latency from dispatch to response and scheduled latency from intended dispatch to response. The latter includes backlog in the load generator. Both use nearest-rank percentiles with microsecond resolution. Requests belong to the minute in which they were due. Throughput buckets use actual completion timestamps. Responses after the last boundary count toward the overall rate over actual elapsed time and stay outside the final wall-clock bucket.
5. Wait for holds and the outbox to drain. Stream the orders, ticket projections, event keys and inbox receipts in index order. Verify each response ID against its request key, buyer, seat, price, terminal state and version. Require exactly two event versions and two receipts per order. Confirm that no seats remain occupied, no payments exist and all orders expired. Database scans and the drain are outside the latency interval.

The 30-minute test requires zero failures, a clean audit, at least 5,000 successful holds/s and P99 under 100 ms. The [driver](../../cmd/resload/soak.go) reports every minute as well as the aggregate. Each raw JSON file includes one-second completion counts. A minute exceeding 5,000/s on average can contain a slower second.

## Changes under test

- A longer admission lease spreads renewals, while the first thousand waiting positions continue polling at the normal rate. Distant waiters still renew within the 45-second heartbeat lifetime. The tradeoff is slower recovery of slots when clients disappear. The normal lease remains 20 seconds.
- An optional [Redis pipeline](../../cmd/server/redis_pipeline.go) groups up to 64 independent commands. Every Lua script remains atomic and every caller receives its own result. Reservation transactions can include up to 96 buyers, with complete rollback and isolated retry after a conflict.
- Time-prefixed, randomly suffixed order IDs improve InnoDB insertion locality. Fresh tables reuse the owner prefix of the idempotency index for history queries. Existing databases retain their older secondary index. The event relay and consumer handle batches up to 512. The consumer writes the publication timestamp with its deduplication receipt and projection, eliminating one outbox update per message.
- The load generator keeps exact frequency counts for heartbeat latency instead of retaining millions of duplicate measurements. The client still records every HTTP reservation latency and order ID.
- The second completed run uses a millisecond prefix and 26 random bytes for new buyer IDs. The HMAC signature and admission checks stay the same. Buyers who arrive together have nearby keys in the owner and active-hold indexes. The driver rotates through buyers in entry order, so different access patterns may see a smaller benefit.
- The two completed runs allowed 1,536 outstanding requests and 512 HTTP connections. A [separate experiment](expanded-pool.log) increased the pool to 1,536 connections. One attempt received no usable response and the corresponding key was absent from MySQL. The error code 0 is the driver's local failure marker. It does not identify the cause. The trial was stopped and the 512-connection limit was retained.

## Reproduce the direct run

The recorded native environment used macOS on an Apple M4 with 16 GB of memory, Go 1.25.5, MySQL 8.0.44, Redis 8.4.0 and Kafka 3.9.1. Use a fresh, isolated database, an empty Redis instance and an unused Kafka topic. Plan for tens of gigabytes of temporary data. Keep the database, broker, cache, application and load driver on loopback. Each run leaves its history intact.

Both full runs used MySQL binary logging with `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`, `binlog_row_image=MINIMAL` and no transaction compression. The redo log capacity was 6 GiB with a 64 MiB log buffer. Both the adaptive hash index and separate log writer threads were off. The isolated Redis instance had persistence disabled. One KRaft broker hosted three partitions with replication factor one.

| Setting | First completed run | Second completed run |
|---|---|---|
| MySQL buffer pool / instances | 4 GiB / 8 | 4 GiB / 8 |
| Page size / flush method | 16 KiB / `fsync` | 16 KiB / `fsync` |
| I/O capacity / maximum | 1,200 / 12,000 | 1,200 / 12,000, then 650 / 3,000 |
| LRU scan depth | 128 | 128 |
| Adaptive flushing / dirty pages low water marks | 10 / 10 | 10 / 10, then 25 / 40 |
| API `GOMAXPROCS` / `GOGC` / MySQL pool | 4 / 150 / 12 | 4 / 150 / 12 |
| Client `GOMAXPROCS` / `GOGC` | 3 / 55 | 3 / 55 |

The second run began with the first profile. At 06:08:11 UTC on January 2, 2027, about 700 seconds into the test, the database background flushing settings changed. No durability settings changed. The client and server ran on a shared laptop, so the measurements include background activity and changes in system scheduling.

To repeat that adjustment, use an administrator connection to the **isolated benchmark database only** at the same point in the run.

```sql
SET GLOBAL innodb_io_capacity = 650;
SET GLOBAL innodb_io_capacity_max = 3000;
SET GLOBAL innodb_adaptive_flushing_lwm = 25;
SET GLOBAL innodb_max_dirty_pages_pct_lwm = 40;
```

The following commands assume a local MySQL account named `ticket` with access to the fresh database. Substitute the credentials and advertised loopback ports for your isolated services. Create the database as an authorized administrator.

```sql
CREATE DATABASE endurance_load CHARACTER SET ascii COLLATE ascii_bin;
```

From the repository root, build both programs and start the server.

```sh
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/resload ./cmd/resload
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:13326)/endurance_load'
export REDIS_ADDR=127.0.0.1:16461 KAFKA_ADDR=127.0.0.1:19106
export KAFKA_TOPIC=local.endurance.v1 HTTP_ADDR=127.0.0.1:18190
export RATE_LIMIT_PROFILE=benchmark QUEUE_RATE=12000 QUEUE_MAX_ACTIVE=160000
export QUEUE_LEASE_SECONDS=120 HOLD_SECONDS=8 MYSQL_POOL_SIZE=12
export METRICS_ENABLED=1 RESERVATION_BATCH_MS=9 REDIS_BATCH_US=650
GOMAXPROCS=4 GOGC=150 bin/server > bin/server.log 2>&1 &
server_pid=$!
```

Wait for startup and run the following in the same shell. The driver refuses a non-loopback database, a database name without the `_load` suffix or existing orders. Use a new database and topic for each repetition.

```sh
curl -fsS http://127.0.0.1:18190/api/health
GOMAXPROCS=3 GOGC=55 bin/resload -mode soak -port 18190 \
  -population 200000 -max-active 160000 -ramp 65s \
  -inventory 124800 -hold 8s -rate 5100 -min-rps 5000 \
  -seconds 1800 -drain 120s > bin/endurance.json
kill -TERM "$server_pid"
```

To check the committed evidence without starting services, run `node scripts/verify-soak.mjs --evidence`. This validates the sample counts, throughput and audit, and checks that each report states its actual outcome. Running without `--evidence` also enforces the strict latency gate on the latest full run and currently exits with an error. Run `node scripts/benchmark-charts.mjs` to regenerate the charts.

## Scope

The [loopback benchmark profile](../../docs/request-limits.md) bypasses the shared source IP budget and non-reservation quotas because the client represents the entire crowd from one address. Signed sessions, live admission, per-session reservation limits, seat locks, the durable booking transaction and asynchronous delivery remain active. Production-style limits are tested separately. Trace export was disabled. The result covers distinct cycling holds over pooled HTTP. It says nothing about payment-provider capacity, 200,000 simultaneous TCP connections, a public network or the maximum sustained rate of the replicated deployment.
