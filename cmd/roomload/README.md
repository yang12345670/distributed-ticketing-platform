# Waiting room load test

The measurements below predate adaptive polling in large rooms. See the [three-replica benchmark](../../benchmarks/scale/README.md) for the current mixed workload.

This client models independent users of the production waiting room over HTTP. Each user receives a different signed bearer token from `POST /api/session`, joins through `GET /api/queue`, and renews after the delay specified by the server's `retryMs`. The 20-second ramp starts after token creation. Users who have already joined continue polling throughout the ramp. The 60-second measurement window starts after the last initial request completes.

## Reproduce

Use the [benchmark profile](../../docs/request-limits.md#local-load-tests) only for isolated loopback clients that simulate many users from one address. Keep the standard profile for public traffic.

Use a dedicated local stack with the server's normal MySQL and Kafka settings. Start a separate Redis instance and point the server at it. Run each command in its own terminal from the repository root.

```sh
redis-server --port 16390 --bind 127.0.0.1 --save '' --appendonly no
```

```sh
HTTP_ADDR=127.0.0.1:18191 REDIS_ADDR=127.0.0.1:16390 \
  RATE_LIMIT_PROFILE=benchmark QUEUE_MAX_ACTIVE=100 QUEUE_RATE=20 go run ./cmd/server
```

```sh
go run ./cmd/roomload -users 100000 -workers 128 -ramp 20s -hold 60s > room-result.json
```

The load client accepts numeric loopback addresses only. Use `-api` and `-redis` to select other local ports. If changing the server's admission cap, set `-max-active` to match. The client refuses a nonempty room. Before repeating, wait for the room's idle key expiry (90 seconds) or restart the isolated, nonpersistent Redis instance.

## Reading the JSON

- `Session`, `Join` and `Renewal` report the session creation, first queue requests, and subsequent queue requests, respectively. Latencies are nearest-rank percentiles in microseconds from HTTP dispatch through JSON decoding.
- `SteadyPoll` includes polls that started and ended within the hold window. `SteadyRPS` divides that count by the window length. `SteadyScheduleLag` measures client delay from the requested next poll to dispatch, separately from HTTP latency.
- Each second a Redis script reads server time and counts live waiting heartbeats and live admission leases atomically. It also checks the FIFO sequence. An expired user rejoining would increase that sequence beyond the number of users. A final sample runs after in-flight responses drain.
- A passing run requires unique sessions, successful queue responses, at least one steady poll from every user, and all users live at every sample with no admissions beyond the cap. Any request error, invalid response or failed sample yields a nonzero exit.

This measures concurrent sessions in a polling application. A bounded pool reuses up to 128 HTTP connections. The run excludes browser rendering, seat maps, orders, payment, WAN latency and TLS. It does not simulate 100,000 simultaneous TCP connections or 100,000 requests in flight.

## Recorded local run

[Raw measurements](result.json) were collected with the defaults above. The HTTP client, Go server and standalone Redis 8.4.0 ran on the same Apple M4 host with 16 GiB RAM and Go 1.25.5. The server used the default admission policy. This run isolated waiting-room traffic from reservation load.

| Measurement | Observed |
|---|---:|
| Distinct signed sessions | 100,000 |
| Ramp / full-population interval | 20 s / 60 s |
| Live sessions at all 61 checks | 100,000 |
| Waiting / admitted at final check | 99,900 / 100 |
| Completed polls in the full-population interval | 1,499,713 |
| Polls per second in that interval | 24,995.22 |
| Poll P50 / P95 / P99 in that interval | 0.223 / 1.345 / 3.656 ms |
| Client dispatch delay P95 in that interval | 0.099 ms |
| Fewest completed polls per session in that interval | 12 |
| HTTP or response validation errors | 0 |

## Repeat after queue tuning

[Repeat measurements](result-after.json) used the same waiting-room settings with the revised Lua script. All 100,000 users remained live in 61 checks during the 60-second window with zero errors and at least 12 polls per user. The repeat recorded 24,986 polls/s and a 3.546 ms poll P95. A separate Docker recovery test ran concurrently on the host, so compare these runs as capacity checks rather than an isolated latency comparison. See the [mixed run](../../benchmarks/README.md) for reservations and polling on the same API and Redis instance.
