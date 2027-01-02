# Recovery under a Kafka outage and an API crash

Run from the repository root on a host with Node.js 24 or later, Docker, and Compose v2. The test builds the application and creates a fresh Compose project with an ephemeral loopback port and a private MySQL volume. Only services in that project are stopped or killed. The test removes its containers, volumes and locally built image on exit.

```sh
node scripts/recovery-load.mjs > recovery.json
```

For standalone Docker Compose, set `COMPOSE_BIN` to the executable path. The Docker CLI must also address the same daemon. Progress goes to stderr. A nonzero exit means the test failed.

## Workload and assertions

1. Start the Go API, MySQL, Redis and Kafka. Issue 96 independent sessions and assign one seat to each. Use a single hold and cancellation to confirm both events have reached the inbox before the fault.
2. Stop Kafka. Reuse the 96 seats across 903 reservations and cancellations, then reserve and pay for all 96 seats. Each reservation uses an admission check and a unique idempotency key within its session. These 999 orders leave 1,998 events undelivered. Each wave runs up to 96 sessions in parallel. The current driver waits one second between waves to respect the standard per-session and per-IP reservation budgets.
3. Check every order history against the original HTTP responses, check that all 96 seats are sold and confirm every paid ticket is pending. Verify the counts and relationships in MySQL. Kill the API with SIGKILL, restart it with Kafka still stopped and repeat the checks.
4. Start Kafka and poll the 96 order histories in parallel, at least 550 ms between sweep starts. Require all 96 tickets, 1,000 matching order projections, 2,000 distinct inbox receipts and zero pending outbox events. Every seat must point to its paid order, each paid order must own its seat and no seat may have multiple active orders. Compare the entire seat map with the snapshot from before the API crash.

The 30-second gate starts immediately before the Kafka start command. It ends after the final API and database checks, including broker startup and consumer group rebalancing. The report also records the first successful sweep of all tickets, time from the API kill and time since Kafka stopped. These intervals include different amounts of deliberate downtime. No order history or seat data is edited outside the application.

## Historical results

The measurements below predate [request limits](../../docs/request-limits.md). The original workload had no pause between waves and polled every 200 ms. Compare broker restart times separately from deliberate downtime.

The client ran on an Apple M4 host with Node.js 25.2.1. Colima had three virtual CPUs and 4 GiB RAM. The application, MySQL 8.4, Redis and Kafka each ran in one container. Each run used a fresh volume, a cap of 500 active admissions, 500 admissions per second and a five-minute hold.

| Observation | [Run 1](run-1.json) | [Run 2](run-2.json) | [Run 3](run-3.json) |
|---|---:|---:|---:|
| Broker start to 96 available tickets | 12.003 s | 12.668 s | 11.935 s |
| Broker start to full verification | 12.234 s | 12.854 s | 12.222 s |
| API kill to full verification | 12.579 s | 13.407 s | 12.607 s |
| Broker stopped to full verification | 13.589 s | 15.023 s | 13.260 s |
| Pending events before recovery | 1,998 | 1,998 | 1,998 |
| Pending events after recovery | 0 | 0 | 0 |
| Matching projections / orders | 1,000 / 1,000 | 1,000 / 1,000 | 1,000 / 1,000 |
| Inbox receipts / committed events | 2,000 / 2,000 | 2,000 / 2,000 | 2,000 / 2,000 |
| Oversold seats, seat mismatches or projection discrepancies | 0 | 0 | 0 |

Run 1 used an earlier implementation. A subsequent attempt failed during the workload when MySQL rolled back a transaction with error 1213 and the API returned HTTP 503. That attempt stopped before recovery and produced no recovery timing. The booking service now retries a confirmed deadlock rollback up to three times with jitter. It propagates ambiguous failures such as a lost connection during commit.

Runs 2 and 3 included the deadlock retry. Both met the 30-second recovery target for the injected backlog. These two observations cannot establish a recovery percentile. MySQL remained available throughout.

## Recovery with shared request limits

The [subsequent run](standard-limits.json) used the default request limits and paced repeated actions by each buyer. After one warm-up cancellation, the test stopped Kafka, created another 999 orders and killed the API process. After restart, the database contained 904 cancelled orders, 96 paid orders and 2,000 events. All 96 tickets became visible 12.015 seconds after broker startup. The final check found zero missing events, incorrect receipts, mismatched seats or pending deliveries.
