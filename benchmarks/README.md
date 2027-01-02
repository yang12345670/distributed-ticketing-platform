# Soundstage load test report

See the [30-minute endurance test](endurance/README.md) for rotating reservations, the [HA drill](../deploy/ha/README.md) for data-service failover and the [CI workflow](../.github/workflows/verify.yml) for the shorter regression workload. For the earlier three-replica results, see [200,000 sessions, 5,000 TPS and hold expiration](scale/README.md). The single-instance measurements below describe the earlier 100,000-session milestone at `20a1a4a`.

## Earlier single-instance results

**All measured targets passed on one Apple M4 host.** The combined test kept 100,000 sessions live while 63,000 buyers reserved different seats through the HTTP API. Each successful response matched a committed MySQL order and its seat. The slowest one-second interval still completed 2,055 reservations.

| Target | Observed | Evidence |
|---|---|---|
| 100,000 concurrent waiting-room users | 100,000 live sessions at all 61 checks over 60 s, zero poll errors | [Waiting room](../cmd/roomload/result-after.json) |
| At least 2,000 reservations/s | 2,099.01 successful holds/s over 30.014 s, zero conflicts or failures | [Combined run](reservations/mixed.json) |
| Reservation P95 under 100 ms, excluding queue time | 26.46 ms P95 and 33.26 ms P99 under combined load | [Combined run](reservations/mixed.json) |
| Zero overselling | 63,360 attempts for 96 seats, exactly 96 paid orders and 63,264 expected conflicts | [Payment race](reservations/paid-races.json) |
| Recovery within 30 s | Full verification 12.854 s and 12.222 s after Kafka startup began | [Recovery run 2](recovery/run-2.json) and [run 3](recovery/run-3.json) |
| Zero inventory discrepancies after faults | All 96 seats, 1,000 orders and 2,000 event receipts reconciled in both final runs | [Fault protocol](recovery/README.md) |

## What the combined run measured

After a 20-second ramp, 65,000 sessions held admission leases and 35,000 remained in the FIFO queue. All 100,000 renewed throughout a 35-second window. Redis confirmed the live population in all 36 samples. The same API instance served 28,586 polls/s and the reservation traffic. Every client completed at least six renewals.

The driver scheduled 2,100 new reservations per second independently of prior responses. Timing started at HTTP dispatch and ended after decoding the response. It included the Redis admission check, seat guard, MySQL transaction and outbox write. P95 including client dispatch delay was 26.606 ms. Queue time, payment, and asynchronous ticket delivery were measured separately or excluded. The first SQL check, 31 ms after the last worker completed, found zero pending events.

The demo has 96 seats. For the throughput test the driver inserted 63,000 additional seat rows in a disposable database and raised the active cap to 65,000 with a base rate of 6,000 admissions/s. The separate minute-long waiting-room test used the demo cap of 100 and base rate of 20/s. That run served 24,986 polls/s at 3.546 ms P95.

A [60-second repeat without the background polling population](reservations/sustained.json) created 126,000 distinct orders. Every second completed at least 2,097 holds. P95 was 1.584 ms, P99 was 4.315 ms, and all 126,000 event receipts were present at audit. This run and the payment race used the same single-instance build.

## What changed during testing

| Standalone 30-second test | [Baseline](reservations/baseline.json) | [After batching and database changes](reservations/distinct.json) |
|---|---:|---:|
| Successful holds | 63,000 | 63,000 |
| Reservation P95 | 2.367 ms | 1.535 ms |
| Events pending at the first check | 33,200 | 0 |
| Time to observe an empty backlog | 20.415 s | 0.024 s |

The baseline used commit `7ff5d6b` with the seat ID validator extended for the larger inventory. Fast reservation responses hid a growing delivery backlog. The relay and consumer now process up to 256 events per batch. The consumer commits Kafka offsets only after MySQL commits the matching inbox entries and order projections. New reservations also avoid a redundant idempotency lookup. The database still enforces uniqueness.

An [early combined run](reservations/mixed-before-lock-order.json) logged eight MySQL deadlocks as event workers locked the same rows in different orders. Locking outbox rows in primary-key order eliminated those errors in the next two combined runs. The Redis script now skips unnecessary work when the room is full. P95 client delay in dispatching a scheduled queue poll fell from [642 ms](reservations/mixed-before-queue-tuning.json) to [250 ms](reservations/mixed.json). This delay is separate from reservation latency.

## Contention and failure recovery

In the [96-seat hold test](reservations/hot.json), 63,000 attempts produced 96 holds and 62,904 HTTP 409 responses. The payment race sent bursts of 64 buyers to one seat and completed simulated payment for every winner. P95 for the reservation step was 7.381 ms across all attempts and 7.738 ms among winners. Conflicts count only in the contention tests. The successful reservation rate above counts new orders exclusively.

For recovery, the driver stopped Kafka, created 999 additional orders, checked inventory, killed the API process and restarted it before bringing Kafka back. One early attempt failed with HTTP 503 when MySQL aborted a transaction during rapid cancellation and rebooking. The service now retries confirmed deadlock rollbacks up to three times. Both final runs cleared 1,998 pending events and verified every order. Even including the workload while Kafka was stopped, the slower run completed in 15.023 s. MySQL stayed online.

## Scope and reproduction

The Go 1.25.5 client and server shared a 16 GiB Apple M4 host with Redis 8.4.0, MySQL 8.0.44 and one Kafka 3.9.1 broker. MySQL used a 768 MiB InnoDB buffer pool, binary logging, `sync_binlog=1` and `innodb_flush_log_at_trx_commit=1`. MySQL reported occasional waits for its 100 MiB redo log to free space during both the combined and minute-long runs. Longer tests should track those waits alongside tail latency. Recovery used a separate local Docker stack with three virtual CPUs and 4 GiB of RAM.

The clients used signed sessions and pooled loopback HTTP connections, with 128 polling workers and up to 512 reservation connections. The tests establish short-duration capacity for these workloads. They do not measure 100,000 simultaneous sockets, a browser rendering the full venue, public network or TLS latency, multi-node failover, or long-term production capacity. Payments were simulated.

Reproduce each workload in an isolated environment using the [waiting-room instructions](../cmd/roomload/README.md), [reservation protocol](reservations/README.md) and [recovery protocol](recovery/README.md). Each driver reports JSON and exits with an error if its checks fail.
