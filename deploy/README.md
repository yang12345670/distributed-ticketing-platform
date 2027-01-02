# Three Go replicas behind Nginx

Use the [cluster overlay](../compose.cluster.yaml) to run three copies of the same Go server behind one gateway. They share a Redis waiting room, MySQL inventory and signing key, Kafka topic, and consumer group. Each replica also runs expiration and event workers. A browser can move between replicas without a sticky session.

## Run locally

From the repository root, use Docker Compose v2.24.4 or newer. The project name and port below keep this stack separate from a demo on port 8080.

```sh
export APP_PORT=18080
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml up -d --build --wait gateway
curl -fsS http://127.0.0.1:18080/api/health
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml ps
```

Open [Soundstage](http://127.0.0.1:18080). Only Nginx publishes an application port. The health check reaches a Go replica through Nginx and verifies MySQL and Redis. A successful check shows that the gateway can serve requests. The verification script below checks each replica separately.

To enable the [monitoring overlay](../compose.monitoring.yaml), add `-f compose.monitoring.yaml` after the cluster overlay and omit the final `gateway` argument so all services start. Prometheus discovers the individual `app` addresses via Docker DNS and scrapes their private `/metrics` endpoints. The gateway returns 404 for that path.

To stop the cluster, use the same file list. A normal shutdown retains the MySQL volume.

```sh
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml down
```

## Routing and failure behavior

- The [Nginx upstream](nginx/cluster.conf) uses round robin. It refreshes the Docker DNS records for `app:8080` every two seconds. A shared upstream zone lets both workers track failures. A failed peer is temporarily skipped for two seconds.
- The [proxy settings](nginx/gateway.inc) allow up to 50,000 requests per persistent connection. Each worker keeps up to 1,024 idle upstream connections for reuse. The connection timeout is one second, with ten-second send and fifteen-second read timeouts.
- A connection error or timeout can trigger a retry on a different peer, up to three attempts within a three-second retry window. Nginx does not replay a POST after sending it upstream. If an API process dies during a write, a client can still lose the response. Check order history and reuse the same idempotency key when retrying a reservation.
- A request carrying an `X-Request-ID` header opts into route tracing. Nginx returns its own generated ID and logs that ID, upstream address and response status inside the gateway. The trace excludes the client-supplied ID, session token and request body.
- The cluster sets `RESERVATION_BATCH_MS=6` to group up to 96 holds per transaction. The cluster also pipelines up to 64 independent Redis commands over a 500 µs window. Set `RESERVATION_BATCH_MS` or `REDIS_BATCH_US` to 0 to disable the corresponding optimization. The cluster default `MYSQL_POOL_SIZE` of 12 applies to **each** Go process. Allow capacity for up to 36 application connections plus administration and other clients. Check the database connection budget before scaling further.
- This setup tolerates the loss of an API replica. The single gateway, MySQL, Redis and Kafka broker still have separate failure modes. Kafka outages can delay ticket issuance even when the health check succeeds.

## Verify a reservation across replicas

Use Node.js 24 or newer and a Docker CLI connected to the same daemon as Compose. Set `COMPOSE_BIN` if using a standalone Compose executable.

```sh
node scripts/verify-cluster.mjs > cluster-verification.json
```

The [verification script](../scripts/verify-cluster.mjs) creates a temporary Compose project, volume and ephemeral loopback port. It verifies private metrics on each replica and checks that all three replicas handle attempts by 64 independent buyers for seat A1. Exactly one buyer must win.

The script matches the winning request to the gateway trace and kills that specific Go container. It retries the hold with the original key and completes payment through the survivors. The ticket must appear before the failed replica restarts. After restart, all three replicas must return the same paid ticket. The final audit checks the seat map, one paid order, two outbox events, two inbox receipts, one paid projection and zero pending events. The script removes the temporary project at exit.

The JSON report uses Compose replica numbers. Timings start before the kill command and include container inspection, routing checks and client work. They describe one injected failure and do not estimate a production recovery percentile.

## Native benchmark gateway

Use the [benchmark profile](../docs/request-limits.md#local-load-tests) only for isolated loopback clients that simulate many users from one address. Keep the standard profile for public traffic.

The [native configuration](nginx/native.conf) uses the same proxy rules with three fixed loopback upstreams. Use the [200,000-session protocol](../benchmarks/scale/README.md) to prepare an empty, dedicated MySQL database ending in `_load`, a fresh Redis instance, a new Kafka topic, and the Go binaries. Export the same service addresses and queue settings to all replicas and the load client. Use the following commands in separate terminals in place of the single server.

```sh
HTTP_ADDR=127.0.0.1:18191 METRICS_ENABLED=1 RATE_LIMIT_PROFILE=benchmark bin/server
HTTP_ADDR=127.0.0.1:18192 METRICS_ENABLED=1 RATE_LIMIT_PROFILE=benchmark bin/server
HTTP_ADDR=127.0.0.1:18193 METRICS_ENABLED=1 RATE_LIMIT_PROFILE=benchmark bin/server
```

From the repository root, run the following in another terminal with Nginx installed. The temporary prefix keeps the PID file and temporary directories separate from any existing Nginx installation.

```sh
prefix=$(mktemp -d)
config="$PWD/deploy/nginx/native.conf"
nginx -e stderr -p "$prefix/" -c "$config" -t
nginx -e stderr -p "$prefix/" -c "$config"
for port in 18191 18192 18193 18190; do
  curl -fsS "http://127.0.0.1:$port/api/health"
done
```

Send the load to port 18190 using `bin/resload -port 18190` with the desired workload flags. Scrape `/metrics` directly on ports 18191 through 18193 for per-process counts. To stop this gateway, use the terminal that holds its temporary prefix and configuration path.

```sh
nginx -e stderr -p "$prefix/" -c "$config" -s quit
```

Stop the three benchmark servers in their own terminals. Start each new workload with separate disposable data.


## Resource usage

The cluster overlay limits the local broker heap to 256 MiB by default. Set `KAFKA_HEAP_OPTS` to override the JVM options. The heap limit excludes the operating system page cache. On small Docker VMs, run the isolated load, browser and recovery tests sequentially or place them on separate runners. Each script starts its own database, Redis instance and broker.
