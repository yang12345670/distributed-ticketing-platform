# Booking reconciliation

Each API process runs a background worker. The workers share one MySQL checkpoint and can resume a partial sweep after a restart. They report discrepancies for operator review. They never charge a buyer, release inventory or rewrite a ticket.

## What gets checked

| Category | Expected records |
|---|---|
| `order` | A positive price and a valid lifecycle version. A hold must not stay open beyond its deadline and the configured grace period. |
| `inventory` | All 96 venue seats exist. Each held or paid order owns its seat. No claim can belong to a cancelled, expired, missing or unrelated order. Synthetic seats are allowed. |
| `payment` | A paid order has one matching CNY capture for the same buyer and amount. No other order has a capture. An orphan capture is a discrepancy. |
| `delivery` | The current order version has an outbox event. Once acknowledged it has a matching inbox receipt. An event waiting beyond the grace period is overdue. |
| `ticket` | The projected order agrees with the owner, seat, price, timestamps, version and status. A projection cannot refer to a missing order. |

A terminal event can arrive after the original hold. While the current event awaits delivery, the projection can still be absent or show its previous held version. A delayed event is counted under `delivery`. An incorrect owner or price is flagged immediately. The worker checks the current order version. For historical event recovery see the [event delivery guide](../events/README.md).

## Simulated payment records and upgrades

[Checkout](../booking/store.go) records the payment in `payments` inside the transaction that changes the order and appends the paid event. The order ID is the receipt's primary key. Capture requires the same order to still own the seat. Replaying a payment leaves the original receipt intact.

Before upgrading an existing database, stop old API writers. The [schema initializer](../booking/schema.go) imports earlier paid orders once, marking their receipts `source='legacy'` with a null capture time. The import and its `booking_migrations` marker commit together. A subsequent startup leaves a missing receipt visible to reconciliation. New checkouts use `source='checkout'` and a database capture timestamp. All payments are simulated. The ledger cannot verify a real payment provider's settlement.

## Automatic checks

| Environment variable | Default | Purpose |
|---|---:|---|
| `RECONCILE_INTERVAL_SECONDS` | 10 | Minimum time between committed pages across all replicas |
| `RECONCILE_BATCH_SIZE` | 256 | Maximum rows per source per page, from 1 to 4,096 |
| `RECONCILE_GRACE_SECONDS` | 60 | Allowance for expiration and asynchronous event delivery |

Each page locks only the checkpoint row in `reconciliation`. A worker checks the database clock, reads an indexed page from each unfinished source and saves the next positions in the same transaction. The business records are read from a consistent snapshot without taking row locks. A failed page rolls back and a later worker retries it. Pages have a five-second time budget.

A sweep records the highest primary key in each table when it starts. Later writes behind a cursor or beyond its upper bound may first appear in the next sweep. Each page has its own snapshot. On a large history, a complete sweep can take substantially longer than the page interval. Tune page size and frequency against database capacity. For a single point-in-time check, use the command below.

## Run a strict full audit

Pause incoming purchases, allow time for overdue holds to expire and wait for the outbox to drain. Keep the workers running during the drain. In the default Compose deployment, run the following from the repository root.

```sh
docker compose exec -T app /server reconcile
```

For a local build, point `MYSQL_DSN` at the initialized database. An account with read access to the booking and event tables is sufficient for a direct MySQL connection.

```sh
mkdir -p bin
go build -o bin/server ./cmd/server
bin/server reconcile
```

The command skips schema setup. It scans every source in one read-only repeatable snapshot and applies zero grace. It leaves the shared checkpoint untouched. A full scan can retain old InnoDB row versions, so schedule it away from peak writes.

| Exit code | Meaning |
|---:|---|
| 0 | Completed without discrepancies |
| 1 | Completed with findings. Inspect the JSON report. |
| 2 | The audit could not finish or write the report. Check database access and schema readiness. |

Reports include record totals, counts by category and up to three examples per category. One order may fail multiple checks. The worker logs newly sampled examples with internal order or seat keys. Keep these diagnostics private. Use the example ID to inspect the affected records through a trusted database connection. Check payment and ownership discrepancies before allowing a replacement purchase. For delayed events, inspect Kafka availability and delivery backlog before considering any data repair.

## Metrics

With `METRICS_ENABLED=1`, each replica serves its latest checkpoint snapshot from memory on its private `/metrics` endpoint. Scraping the endpoint never starts an audit.

- `ticketing_reconciliation_worker_up` is 1 after a successful checkpoint read or advance and 0 after a failure.
- `ticketing_reconciliation_page_timestamp_seconds` and `ticketing_reconciliation_completed_timestamp_seconds` track the latest page start and completed sweep. Zero indicates no observation yet.
- `ticketing_reconciliation_checked`, `ticketing_reconciliation_pending` and `ticketing_reconciliation_findings` expose the order count, recent pending deliveries and failed checks. The `phase` label distinguishes `current` from `last`. Findings use the five fixed category labels above.

Use the maximum across replicas to avoid double-counting the shared checkpoint. This PromQL query surfaces any observed failure category.

```promql
max by (phase, category) (ticketing_reconciliation_findings) > 0
```

Monitor worker health and checkpoint age separately. A stalled worker can keep serving a previously clean result.
