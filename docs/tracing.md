# Trace a reservation through Kafka

The optional [tracing overlay](../compose.tracing.yaml) sends OpenTelemetry spans to the local Jaeger collector over OTLP/HTTP. For a separate test stack, run the following commands from the repository root. Full sampling makes the check deterministic. Pick unused loopback ports if another deployment is running.

```sh
export APP_PORT=18080 JAEGER_PORT=16686 TRACE_SAMPLE_RATIO=1
docker compose -p soundstage-traces -f compose.yaml -f compose.cluster.yaml -f compose.tracing.yaml up -d --build --wait
node scripts/verify-traces.mjs
```

For an existing local tracing deployment with full sampling, set the two port variables and run only the Node.js command. Use a quiet deployment with an available seat and room for a new buyer. The [check](../scripts/verify-traces.mjs) uses a fresh signed session, reserves one seat and cancels it before querying Jaeger. It verifies the cancelled order and released seat. The database keeps one cancelled order and its events. No payment is made.

The script follows each sampled HTTP response’s `X-Trace-ID` to Jaeger and waits up to 60 seconds for asynchronous delivery. It verifies parent IDs, service names and operation names, then checks returned traces for the session token, session identity, order ID and reservation key. The queue request also supplies a fresh W3C `traceparent` and checks the incoming trace and parent IDs. Use `TRACE_PARENT_TEST=0` to omit that additional check.

In [Jaeger](http://127.0.0.1:16686), choose **soundstage** and **POST /api/orders**. The server span has two children, `redis.admission` and `booking.reserve`. The reservation passes its context through the MySQL outbox to `kafka.publish`. The producer passes its context in a Kafka header to `kafka.project`. These later spans can finish on a different replica after the HTTP response. Cancellation creates a separate trace with the templated route `POST /api/orders/{id}/cancel`.

The overlay defaults to sampling 5% of new traces. The app follows incoming sampled parent context. Keep the local viewer private. Without `OTEL_EXPORTER_OTLP_ENDPOINT` the server starts no tracing exporter. Stop the separate stack with the following command.

```sh
docker compose -p soundstage-traces -f compose.yaml -f compose.cluster.yaml -f compose.tracing.yaml down
```
