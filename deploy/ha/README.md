# Replicated data services

Use the [HA overlay](../../compose.ha.yaml) with the [three-replica gateway](../README.md) to test a database, cache or broker outage. The default demo and the standard cluster still use one instance of each data service. The HA deployment has separate volumes, three application replicas and one Nginx gateway.

## Start a separate local cluster

Use Docker Compose v2.24.4 or later. The drill ran with four virtual CPUs and 5 GiB of memory. Run the commands below in Bash from the repository root. The project name isolates the deployment from the default demo.

```bash
export APP_PORT=18082
ha=(docker compose -p soundstage-ha -f compose.yaml -f compose.cluster.yaml -f compose.ha.yaml)
"${ha[@]}" up -d --build --wait gateway
curl -fsS http://127.0.0.1:18082/api/health
"${ha[@]}" ps -a
```

Only [Nginx](http://127.0.0.1:18082) publishes a port on the host. The one-shot `mysql-group` container should exit successfully. For an existing cluster with all database members offline, follow the [complete outage procedure](#complete-mysql-outage) below.

## Failure behavior

| Service | Configuration | What happens when one member fails |
|---|---|---|
| MySQL 8.4 | Three InnoDB servers in single-primary [Group Replication](https://dev.mysql.com/doc/refman/8.4/en/group-replication-configuring-instances.html) with GTIDs | A majority can elect a new primary. The application checks role and writability when connecting and before reusing pooled sessions. It discards a demoted connection before issuing the next statement. |
| Redis 7.4 | One primary, two replicas and three [Sentinels](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/) with quorum two | Sentinel promotes a replica and the Go client reconnects. A newly written lease can be lost because replication is asynchronous. Affected clients may need to rejoin. MySQL still enforces ownership. |
| Kafka 3.9.1 | Three KRaft broker/controllers, three partitions, replication factor three and two required in-sync replicas | Leaders move to surviving brokers. The producer requests all in-sync acknowledgements. The MySQL outbox retains undelivered events during elections. |

A client may see transient errors during an election. Reuse the same idempotency key and inspect order history if a reservation response was lost. Existing orders keep their original identities across API and data-service failovers. No application replica initiates an election or blindly retries an uncertain commit.

A single host, local volumes and one gateway remain shared failure domains. The overlay uses development credentials and plaintext networking and is intended for an isolated local network. A production deployment needs separate failure domains, backups, TLS, managed credentials and independent ingress.

## Configuration

- `MYSQL_GROUP_MEMBERS` lists MySQL endpoints separated by commas. Credentials and the schema still come from `MYSQL_DSN`. Each application process connects only to an online writable primary. Each pool checkout adds a role query. The application account needs read access to `performance_schema.replication_group_members`.
- `REDIS_SENTINELS` lists Sentinel endpoints. `REDIS_MASTER_NAME` defaults to `soundstage`. `REDIS_SENTINEL_PASSWORD` and `REDIS_PASSWORD` are independent. The overlay provides stable Docker DNS names for replicas and Sentinels and keeps their writable configurations on volumes.
- `KAFKA_ADDR` lists all bootstrap brokers. `KAFKA_REPLICATION_FACTOR` controls topic creation and defaults to one outside the HA overlay. An existing topic keeps its replica assignments. The drill checks the actual partition metadata.
- The [bootstrap job](mysql-group.sh) initializes empty MySQL members once, creates a limited application account and enables automatic rejoin after an individual member restart. A restarted database starts read-only.

## Run the failure drill

With Node.js 24 or later and the same Docker daemon, run the independent [verification script](../../scripts/verify-ha.mjs). Set `COMPOSE_BIN` to the full path of a standalone Compose executable if needed.

```sh
node scripts/verify-ha.mjs > ha-result.json
```

The script creates a temporary Compose project, uses an ephemeral loopback port and removes the test containers and volumes afterward. It injects one failure at a time, holding the failed member offline until the transaction completes. It checks that all members rejoin before the next failure.

1. Kill the MySQL primary after a hold. Renew admission with the original session, retry with the original key, compare the order, pay and observe the ticket through the new primary.
2. Wait for the buyer's admission lease to reach both Redis replicas. Kill the Redis primary and wait for all three Sentinels to agree. Reserve and pay without requesting a new admission. This tests an already replicated lease.
3. Compute the actual Kafka partition for a held order. Kill its leader, pay and wait for ticket delivery with one broker down. Verify two in-sync replicas per partition during the outage and three after the broker returns.
4. Compare all three MySQL members with the API seat map. Exactly three orders, payments and tickets, six events and receipts, 93 available seats and zero pending events must remain.

Timings start before the kill command. They include election detection, client calls and polling delays. The script measures one recovery per component under a small workload. The separate throughput benchmark uses a different deployment.

## Recorded local result

The [JSON report](../../benchmarks/ha/result.json) covers the three failures in one disposable deployment. Each buyer received a ticket while the failed server was still down.

| Failed service | New leader | Time to election or promotion | Time to ticket |
|---|---|---:|---:|
| MySQL primary `mysql-1` | `mysql-3` | 22.222 s | 22.775 s |
| Redis primary `redis-1` | `redis-3` | 4.321 s | 4.974 s |
| Kafka broker 1, partition 0 | Broker 2 | Not timed separately | 18.414 s |

An earlier attempt to replay a hold without renewing queue admission returned HTTP 403 after the database election exceeded the default 20-second lease. The recorded drill renews admission before repeating the hold request. Checking an existing order and paying it do not require a fresh lease. The Redis drill issued no second admission request.

All three MySQL members reported three paid orders, three payments, three tickets, six order events, six inbox receipts and zero pending events. The API confirmed the three sold seats and 93 remaining seats. The affected Kafka partition retained two in-sync replicas during the outage and returned to three after restart. The test checks membership at selected times and the final state. It does not simulate network partitions.

## Complete MySQL outage

An individual member normally rejoins automatically. A simultaneous shutdown of **all** MySQL members, including a full `down`, requires a deliberate recovery decision. Keep API traffic stopped and preserve every volume. Never bootstrap a new group if another partition is still accepting writes.

1. Run `"${ha[@]}" up -d --wait mysql mysql-2 mysql-3` and confirm all members are accessible. Allow their automatic join attempts to finish. Check the member state on each server. If a healthy group exists, let peers rejoin it.
2. Only after confirming a complete outage, follow the [MySQL group restart procedure](https://dev.mysql.com/doc/refman/8.4/en/group-replication-restarting-group.html). Ensure Group Replication is stopped on each server. Compare both executed GTIDs and the certified transaction sets from the group applier, including any pending transactions. The former primary may be behind.
3. Set `MYSQL_BOOTSTRAP_MEMBER` to the most advanced hostname, one of `mysql-1`, `mysql-2` or `mysql-3`. Run `"${ha[@]}" up -d --build --wait gateway` with that variable exported, then unset it. The bootstrap job rejects a candidate missing transactions from another server. If histories diverge, keep the group offline and reconcile before continuing.

For inspection, run the following with the same Bash array used at startup. The first Compose service is named `mysql` and has hostname `mysql-1`.

```bash
for host in mysql mysql-2 mysql-3; do
  echo "$host"
  "${ha[@]}" exec -T "$host" bash -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -t' <<'SQL'
SELECT MEMBER_HOST, MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members;
SELECT @@GLOBAL.gtid_executed;
SELECT received_transaction_set FROM performance_schema.replication_connection_status
WHERE channel_name='group_replication_applier';
SQL
done
```

Before accepting traffic, verify that all three databases report the same primary and two online secondaries, both Redis replicas have reconnected and the Kafka topic has three in-sync replicas per partition. Complete-cluster disaster recovery is separate from the single-member drill.
