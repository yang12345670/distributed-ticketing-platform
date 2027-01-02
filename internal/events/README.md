# Event delivery and recovery

MySQL owns the order and seat records. The Kafka consumer maintains a separate copy of each order in `order_projection` for ticket issuance. Replaying a message cannot trigger another payment or reserve a seat again. The orders API returns `ticketReady: true` when the paid projection matches the order ID, owner, seat, and version.

## Configuration

- `KAFKA_ADDR` accepts one or more comma-separated bootstrap broker addresses. The default is `127.0.0.1:9092`. The local demo uses plaintext connections.
- `KAFKA_TOPIC` defaults to `ticketing.orders.v1`. At startup, the worker tries to create a topic with three partitions and a replication factor of one by default. The [HA overlay](../../compose.ha.yaml) sets `KAFKA_REPLICATION_FACTOR=3` and a broker minimum of two in-sync replicas. Existing topics keep their settings. Use separate topics for independent databases. All API instances sharing a database should use the same topic and consumer group, `<topic>.projection`.
- The worker uses MySQL 8.0.19 or later with InnoDB and `SKIP LOCKED`. It stores timestamps in UTC and retains inbox and outbox history indefinitely.

## Delivery guarantees

1. **Commit the order and event together.** For every hold, payment, cancellation, or expiration, `Append` writes a full order snapshot to `outbox` in the same transaction as the order and any inventory changes. A rollback discards both.
2. **Publish with retries.** The relay claims up to 512 events at a time and commits the database transaction before contacting Kafka. It partitions by order ID, compresses each Kafka record batch with LZ4 and waits for all in-sync replicas to acknowledge the write. The Kafka client decompresses records before the consumer checks their bytes against the outbox. If the relay crashes, publication fails, or the consumer has yet to commit, the event becomes eligible for redelivery after its 10-second lease expires. Total recovery time also depends on broker availability and consumer group rebalancing.
3. **Apply each version once.** After the first message arrives, the consumer collects up to 512 records for up to 25 ms. A single MySQL transaction checks each payload against the original outbox bytes, inserts `inbox` records keyed by order ID and version, updates projections, and clears `next_attempt` for matched events. A version 2 snapshot can arrive before version 1. The older snapshot cannot revert a final state to `held`.
4. **Commit the Kafka offset last.** Only after MySQL commits does the consumer commit offsets for the batch. If a projection write fails, MySQL rolls back every inbox entry in the transaction and the consumer retries the entire batch. If the offset commit fails, the inbox filters out replays. The consumer skips malformed messages and messages without an exact outbox match. Any unprocessed original event remains eligible for redelivery.

## Diagnose delayed tickets

The consumer sets `published_at` when committing the matching receipt. Previously published rows retain their original acknowledgement timestamps. A broker acknowledgement alone leaves the retry lease in place. A non-null `next_attempt` means the event is still awaiting processing. This query lists up to 50 pending events in retry order.

```sql
SELECT order_id, version, published_at, next_attempt
FROM outbox
WHERE next_attempt IS NOT NULL
ORDER BY next_attempt, id
LIMIT 50;
```

For a routine outage, restore connectivity or restart the affected service. The relay and consumer resume automatically.

### Rebuild a missing projection

If manual maintenance removed a projection, first confirm the order ID and verify that its original outbox records are intact. Replace the placeholder below with that ID. Both statements apply only if the projection is missing.

```sql
SET @id = 'replace-with-order-id';
START TRANSACTION;
DELETE FROM inbox
WHERE order_id = @id AND NOT EXISTS (
  SELECT 1 FROM order_projection WHERE order_id = @id
);
UPDATE outbox SET next_attempt = UTC_TIMESTAMP(6)
WHERE order_id = @id AND NOT EXISTS (
  SELECT 1 FROM order_projection WHERE order_id = @id
);
COMMIT;
```

The relay can now republish the snapshots, and the consumer can rebuild the projection. This procedure depends on the original MySQL order and outbox records. If the entire database is lost, restore it from a backup.

## Test recovery

Run the following command from the repository root against an empty, dedicated test database. The relay scans its entire outbox. The database user needs permission to create tables and temporary tables. The Kafka test creates and deletes a temporary topic. Tests that lack the required environment variables are skipped.

```sh
TEST_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket_test?parseTime=true' \
KAFKA_ADDR=127.0.0.1:9092 \
go test -race -count=1 -v ./internal/events
```

The tests cover single and multi-order transaction rollback, batch replay, altered payloads, duplicate and out-of-order delivery, consumer write failures, and recovery through a live Kafka broker after a simulated first-send failure.
