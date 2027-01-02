# Soundstage monitoring

The optional dashboard tracks HTTP traffic, reservations, admission, ticket delivery and MySQL pool pressure across the three Go replicas. Prometheus discovers the addresses of the Compose service `app` every five seconds and scrapes each replica directly. Nginx keeps `/metrics` off the public booking route.

## Start the local dashboard

Run these commands from the repository root with Docker Compose v2.24.4 or later and the [cluster overlay](../compose.cluster.yaml). The order of the files matters.

```sh
export APP_PORT=18080
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml -f compose.monitoring.yaml up -d --build --wait
```

Open [Grafana](http://127.0.0.1:3000/d/soundstage/soundstage) and [Soundstage](http://127.0.0.1:18080) in separate tabs. The dashboard refreshes every five seconds and opens on the last 15 minutes. Check [Prometheus targets](http://127.0.0.1:9090/targets) for three healthy addresses under `ticketing`. Let at least two scrapes finish before interpreting rates. A live reservation is needed to estimate latency.

The overlay binds both monitoring ports to loopback. Grafana provides anonymous viewer access to this local demo. Keep both services private. Set `GRAFANA_PORT` or `PROMETHEUS_PORT` to change their host ports. Prometheus keeps seven days of samples in the project's `prometheus-data` volume. Rebuild after editing the [dashboard](grafana/soundstage.json), [data source](grafana/provisioning/datasources/prometheus.yaml) or [scrape settings](prometheus/prometheus.yml).

On first startup with an older database, the app adds `outbox.enqueued_at` to measure event age. The database user needs permission to alter the table. Existing rows get the migration timestamp, so their original waiting time is unknown.

## Dashboard preview

This local Docker check created and cancelled 432 holds through Nginx. All 96 seats were available afterward and the outbox drained to zero. The screenshot shows the top panels during this small traffic check. For the separate 200,000-session test, see the [native benchmark](../benchmarks/scale/README.md).

![Grafana showing all three replicas online, successful holds, latency, waiting room activity and the event backlog](dashboard.png)

## Read the panels

- **Replicas up** counts successful scrapes. Compare it with the intended replica count. A stopped container disappears from DNS and can leave a gap in the timeline. A red collector row means at least one Go process could not read Redis or MySQL. Unavailable gauges are omitted.
- **Successful holds** counts HTTP 200 responses to `POST /api/orders`, including idempotent replays. The outcome chart separates 409 conflicts, 403 admission failures and server errors. Rates use the previous 30 seconds. Check the database audit in the [benchmark report](../benchmarks/README.md) for unique orders.
- **Reservation latency** estimates percentiles from successful server-side requests. The red line marks the 100 ms P95 target. The dashboard combines bucket rates across processes before estimating percentiles. These measurements exclude queue time and the network round trip. The load generator measures latency at the client.
- **Waiting room, overdue holds and pending events** use the maximum across replicas because each observes the same Redis and MySQL records. Adding these observations would count the same people or orders multiple times. Look at the oldest outstanding item alongside its count. A growing outbox age can explain delayed tickets even when payments succeed.
- **MySQL pool utilization and waits** are per Go process. Sustained high utilization with rising wait time indicates pressure on that process's connection pool. Mean connection wait is blank when no calls had to wait.

## Verify the dashboard

Use Node.js 24 or later. The first command checks panel layout and query definitions without any running services. The second reads the deployed dashboard, checks target discovery and metrics, and executes every distinct panel query. Both checks leave application data untouched.

```sh
node monitoring/verify.mjs --offline
node monitoring/verify.mjs
```

For a custom deployment, set `EXPECTED_REPLICAS` and the same host port variables used at startup. To see traffic in the graphs, use the demo to hold a seat, cancel it, then reserve and pay for a seat. The short-lived outbox may clear between scrapes. If overdue holds persist alongside `expire holds` errors, check seat ownership and outbox versions. A failed integrity check rolls back the entire expiration batch. Use the [recovery test](../benchmarks/recovery/README.md) for an isolated, audited outage.

To stop the local stack while retaining both data volumes, run the following command.

```sh
export APP_PORT=18080
docker compose -p soundstage-cluster -f compose.yaml -f compose.cluster.yaml -f compose.monitoring.yaml down
```
