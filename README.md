# scalable-notification-system

<img width="1535" height="1024" alt="ChatGPT Image Aug 18, 2026 at 09_28_08 AM" src="https://github.com/user-attachments/assets/716618e8-72dd-450f-a17a-5839d67c714d" />

<br>
<br>

> **System design question:** marketing wants to send a push notification to
> 1 million users for a Black Friday campaign, instantly. How do you build
> that without melting your servers?

This repo is a hands-on answer. It's a small multi-service system that
implements the standard patterns for this problem — queue-based decoupling,
idempotency, rate limiting, batching, retries with a DLQ, and delivery
tracking — and proves each one out with a runnable, observable test rather
than just a diagram.

It's a learning sandbox, not a production system: no auth/TLS, no real push
provider, no worker autoscaling infra. See [What this skips](#what-this-skips).

## Services

| Service | Role | Port | Own DB |
|---|---|---|---|
| `notification-api` | Accepts a campaign request, publishes one event per user | 8080 | — |
| `notification-worker` | Consumes requests, batches/rate-limits/retries sends to the provider | 8081 | `notification_worker` (5437) |
| `mock-notification-provider` | Simulates a push provider: accepts sends, rate-limits, emits delivery callbacks | 8082 | — |
| `tracking-service` | Consumes delivery callbacks, exposes per-campaign stats | 8083 | `tracking_service` (5439) |

Communication between `notification-api`, `notification-worker`, and
`tracking-service` is Kafka only. `notification-worker` calls
`mock-notification-provider` directly via REST (`/api/notifications/send`,
`/send-batch`) — that's the stand-in for a real push provider's API, which
wouldn't be reachable over Kafka either.
`common` holds the shared Kafka event DTOs (`NotificationRequestedEvent`,
`DeliveryStatusEvent`).

![architecture diagram](docs/architecture.svg)

## Quick start

```bash
docker compose up -d   # Kafka + Kafka UI + both Postgres DBs + Redis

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

`202` means every event was acked by Kafka; `503` (with `failedCount`) means
retry the same request. Notification IDs are derived from `campaignId` +
`userId`, so running this exact request a second time sends nothing new —
change `campaignId` to send again.

Check delivery stats a moment later:

```bash
curl http://localhost:8083/api/campaigns/black-friday-2026/stats
```

## Patterns demonstrated

- **Decoupling via Kafka** — `notification-api` only validates and publishes
  one event per user to `notification-requests`; `notification-worker`
  consumes independently, so a slow provider never blocks the API.
  `notification-requests` is explicitly provisioned with multiple partitions
  (see `notification.kafka.notification-requests.partitions`) so more than
  one `notification-worker` instance can be assigned partitions and consume
  from the same consumer group in parallel — with the broker's single-partition
  auto-create default, extra instances would just sit idle.
- **Idempotency** — a unique-constraint insert into `processed_notifications`
  before every send; redelivering the same notification ID is a no-op.
  `notification-api` derives each notification ID deterministically from
  `campaignId` + `userId`, so this also covers client retries: the API waits
  (up to `notification.campaign.publish-timeout`) for Kafka acks and answers
  `503` with `publishedCount` / `failedCount` if any event wasn't acked; the
  client re-sends the same request and already-published events are dropped
  as duplicates. Side effect: re-sending a campaign to the same users under
  the same `campaignId` is a no-op — use a new `campaignId` to send again.
- **Rate limiting + backpressure** — the provider returns 429 above a
  configurable requests/sec limit; the worker paces itself with a Bucket4j
  token bucket backed by Redis, shared across all `notification-worker`
  instances. That's what makes it safe to run more than one worker: they draw
  from the same bucket instead of each independently sending up to the limit,
  which would multiply the real request rate hitting the provider. (Partition
  count is what lets multiple instances split the consuming work in the first
  place; the shared rate limiter is what keeps them from collectively
  over-driving the provider once they do — both are needed.) Flood the
  system and watch consumer lag build up on `notification-requests` in Kafka
  UI instead of errors cascading.
- **Batching** — the worker consumes in Kafka batch mode and calls the
  provider's `/send-batch` once per poll instead of once per notification.
- **Retry + DLQ** — failures are classified before retrying. Transient
  ones (5xx, 408, 429, network errors, timeouts) go to `notification-retries`
  with exponential backoff, then to `notification-dlq` after 5 attempts
  (`failureType: RETRIES_EXHAUSTED`). Permanent ones (any other 4xx) would
  fail identically on every attempt, so they skip the retry topic and go
  straight to `notification-dlq` (`failureType: PERMANENT`). Either way they're
  persisted and replayable via `notification-worker`'s DLQ API
  (see [Reprocessing the DLQ](#reprocessing-the-dlq)). Trigger the permanent
  path with `userId: "invalid-token-user"` — the provider always rejects that
  one with `422`, and it lands in the DLQ with `retryCount: 0`.
  Note: `/send-batch` reports a per-notification status, so only the
  rejected notification is queued for retry — the rest of the batch is
  delivered normally in the same call and never re-sent. A batch only
  retries in full if the HTTP call itself fails (network error, timeout,
  5xx), since in that case it's unknown which notifications the provider
  actually processed. A whole-batch failure is always retried, even on a 4xx:
  retries re-send each notification individually, so a permanent error is
  classified per notification there instead of dead-lettering the whole batch.
- **Delivery tracking** — the provider asynchronously emits `SENT`, then
  `DELIVERED`/`FAILED`, to `delivery-events`; `tracking-service` aggregates
  them per campaign via `GET /api/campaigns/{campaignId}/stats`. Counters
  are updated with an atomic `INSERT ... ON CONFLICT DO UPDATE` per event
  rather than a read-modify-write, so concurrent `SENT`/`DELIVERED`/`FAILED`
  events for the same campaign can't clobber each other's increments.

## Load testing

```bash
python3 scripts/load_test.py --total-users 10000
python3 scripts/load_test.py --total-users 100000 --chunk-size 1000 --campaign-id my-campaign
```

Stdlib-only, no dependencies to install. While it runs, watch:
- Consumer lag on `notification-requests` in Kafka UI — it should grow and
  then drain as the worker's rate limiter paces itself.
- The provider's logs for 429s if you lower
  `mock.provider.rate-limit.requests-per-second` below the worker's rate.
- `notification-dlq` for growth if you mix in `invalid-token-user` notifications.

## Reprocessing the DLQ

```bash
curl http://localhost:8081/api/dlq

curl -X POST http://localhost:8081/api/dlq/<notificationId>/reprocess
```

Reprocessing calls the provider directly — bypassing `notification-requests`
and the idempotency check, since that ID was already claimed on its first
pass — and deletes the row on success. A permanently-failing notification
(e.g. `invalid-token-user`) keeps returning `502 Bad Gateway` when
reprocessed; that's expected, and mirrors a real DLQ replay once the
underlying cause either has or hasn't been fixed.

## What this skips

- **Worker autoscaling infrastructure.** The pattern being taught is *scale
  workers based on queue depth*, not how to operate a Kubernetes cluster. In a
  real deployment this maps to a k8s `HorizontalPodAutoscaler` driven by
  consumer-group lag (e.g. via KEDA's Kafka scaler). Not implemented here —
  a single worker instance and Kafka's own lag stand in as the observable
  signal. (The rate limiter itself is already safe to scale out — it's the
  orchestration around adding/removing instances that's missing.)
- Auth, TLS, and any real push provider integration (Firebase, APNs, etc.).

## Reference

- [How Do You Send a Push Notification to 1 Million Users Without Melting Your Servers?](https://medium.com/@alitalhacoban/how-do-you-send-a-push-notification-to-1-million-users-without-melting-your-servers-8120c93e5392) — the Medium write-up behind this repo.
