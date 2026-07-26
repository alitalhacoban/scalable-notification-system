# scalable-notification-system

A learning project: how does a notification pipeline stay stable as load grows from
1K to 1M+ users? This simulates "marketing wants to send a million push notifications
instantly on Black Friday, without overwhelming the servers" and builds up the queueing
patterns used to solve that in real systems — decoupling via Kafka, idempotency, rate
limiting, batching, retries with a DLQ, and delivery tracking — each one demonstrated
with a runnable, observable test.

This is a sandbox, not a production system: no auth/TLS, no real push provider, no
worker autoscaling infrastructure. See [What this deliberately skips](#what-this-deliberately-skips).

## Services

| Service | Role | Port | Own DB |
|---|---|---|---|
| `notification-api` | Accepts a campaign request, publishes one event per user | 8080 | — |
| `notification-worker` | Consumes requests, batches/rate-limits/retries sends to the provider | 8081 | `notification_worker` (5437) |
| `mock-notification-provider` | Simulates a push provider: accepts sends, rate-limits, emits delivery callbacks | 8082 | — |
| `tracking-service` | Consumes delivery callbacks, exposes per-campaign stats | 8083 | `tracking_service` (5439) |

All inter-service communication is Kafka only — no direct REST/gRPC between services.
`common` holds the shared Kafka event DTOs (`NotificationRequestedEvent`,
`DeliveryStatusEvent`).

```
notification-api ──▶ notification-requests ──▶ notification-worker ──▶ mock-notification-provider
                                                        │  ▲                      │
                                            notification-retries                  ▼
                                                        │                delivery-events
                                                notification-dlq                 │
                                                (inspect via Kafka UI)           ▼
                                                                          tracking-service
```

## Quick start

```bash
export JAVA_HOME=/Users/coban/Library/Java/JavaVirtualMachines/corretto-21.0.11/Contents/Home  # Lombok needs <JDK25
docker compose up -d   # Kafka + Kafka UI + both Postgres DBs

mvn -pl notification-api spring-boot:run
mvn -pl notification-worker spring-boot:run
mvn -pl mock-notification-provider spring-boot:run
mvn -pl tracking-service spring-boot:run
```

- Kafka UI: http://localhost:8090 — inspect topics, consumer lag, and message contents.
- Postman collections per service live in `postman/`.

Send a campaign:

```bash
curl -X POST http://localhost:8080/api/campaigns \
  -H "Content-Type: application/json" \
  -d '{"campaignId":"black-friday-2026","title":"Black Friday Sale","body":"50% off!","userIds":["user-1","user-2"]}'
```

Check delivery stats a moment later:

```bash
curl http://localhost:8083/api/campaigns/black-friday-2026/stats
```

## What each phase demonstrates

0. **Skeleton** — multi-module Maven build, Kafka + Kafka UI via Docker Compose.
1. **Naive path** — a synchronous loop calling a stubbed provider directly; slow and
   blocking, motivating everything that follows (throwaway code, not in the final services).
2. **Decouple with Kafka** — `notification-api` publishes to `notification-requests`;
   `notification-worker` just consumes and logs.
3. **Real sending** — `mock-notification-provider`'s `/send` endpoint; the worker calls it.
4. **Idempotency** — `processed_notifications` unique-constraint table in the worker;
   redelivering the same notification ID is a no-op.
5. **Rate limiting + backpressure** — the provider returns 429 above a configurable
   requests/sec limit; the worker guards its call rate with a Resilience4j `RateLimiter`.
   Flood the system and watch consumer lag build up on `notification-requests` in Kafka
   UI instead of errors cascading.
6. **Batching** — the worker consumes in Kafka batch mode
   (`spring.kafka.consumer.max-poll-records`) and calls the provider's
   `/send-batch` endpoint once per poll instead of once per notification.
7. **Retry + DLQ** — failed sends go to `notification-retries` with an incrementing
   retry count and exponential backoff (a second consumer group in the same service);
   after 5 attempts they land on `notification-dlq`, where a third consumer group
   persists them for inspection and manual reprocessing via
   `GET /api/dlq` / `POST /api/dlq/{notificationId}/reprocess` on `notification-worker`
   (see [Reprocessing the DLQ](#reprocessing-the-dlq)). Trigger it by sending a
   notification with `userId: "invalid-token-user"` (the provider always rejects it,
   HTTP 422).
8. **Delivery tracking** — the provider asynchronously emits `SENT`, then
   `DELIVERED`/`FAILED`, to `delivery-events`; `tracking-service` aggregates them per
   campaign and exposes `GET /api/campaigns/{campaignId}/stats`.
9. **Load test & observe** — `scripts/load_test.py` fires a large campaign in chunks;
   watch queue depth, rate limiting, and DLQ growth in Kafka UI while it runs (see below).

## Load testing

```bash
python3 scripts/load_test.py --total-users 10000
python3 scripts/load_test.py --total-users 100000 --chunk-size 1000 --campaign-id my-campaign
```

Stdlib-only, no dependencies to install. While it runs, watch:
- Consumer lag on `notification-requests` in Kafka UI (http://localhost:8090) — it
  should grow and then drain as the worker's rate limiter paces itself.
- The provider's logs for 429s if you lower `mock.provider.rate-limit.requests-per-second`
  below the worker's configured rate.
- `notification-dlq` for growth if you mix in `invalid-token-user` notifications.
- `GET /api/campaigns/{campaignId}/stats` on `tracking-service` for the running totals.

## Reprocessing the DLQ

`notification-worker` has a third consumer group (`notification-worker-dlq`) that
persists everything landing on `notification-dlq` into a `dead_letter_notifications`
table, and a small admin API on top of it:

```bash
curl http://localhost:8081/api/dlq

curl -X POST http://localhost:8081/api/dlq/<notificationId>/reprocess
```

Reprocessing calls the provider directly (bypassing `notification-requests` and the
idempotency check, since that notification ID was already claimed on its first pass)
and deletes the row once the send succeeds. A permanently-failing notification (e.g.
`invalid-token-user`) will keep failing synchronously with `502 Bad Gateway` when
reprocessed — that's expected, and mirrors what a real DLQ replay looks like once the
underlying cause (bad token, provider outage, etc.) either has or hasn't been fixed.

## What this deliberately skips

- **Worker autoscaling infrastructure.** The pattern this project is teaching is *scale
  workers based on queue depth (consumer lag)*, not how to operate a Kubernetes cluster.
  In a real deployment, this maps to a Kubernetes `HorizontalPodAutoscaler` on the
  `notification-worker` Deployment, driven by an external metrics adapter (e.g. KEDA's
  Kafka scaler, or Prometheus + `prometheus-adapter`) reporting consumer-group lag on
  `notification-requests` as a custom metric — `kubectl autoscale` itself only
  understands CPU/memory, so lag-based scaling always goes through one of these
  adapters. This project intentionally does not implement or simulate that
  infrastructure; it demonstrates the same shape (backlog absorbed safely) with a
  single worker instance and Kafka's own lag as the observable signal.
- Auth, TLS, and any real push provider integration (Firebase, APNs, etc.).
