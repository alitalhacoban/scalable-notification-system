# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

For the full learning-project plan (goals, phases, and detailed conventions), see `CLAUDE.local.md` — read it in full before making changes. This file covers day-to-day commands and architecture; `CLAUDE.local.md` is the source of truth when the two disagree.

## Commands

```bash
# Required before any mvn command — the default JDK (25) silently breaks Lombok annotation processing
export JAVA_HOME=/Users/coban/Library/Java/JavaVirtualMachines/corretto-21.0.11/Contents/Home

docker compose up -d                              # Kafka, Kafka UI, notification-worker-db, tracking-service-db

mvn install                                       # build all modules (common must build first — others depend on it)
mvn -pl notification-worker install               # build a single module (add -am to also build its dependencies)

mvn -pl notification-api spring-boot:run
mvn -pl notification-worker spring-boot:run
mvn -pl mock-notification-provider spring-boot:run
mvn -pl tracking-service spring-boot:run

mvn -pl notification-worker test                  # run a module's tests
mvn -pl notification-worker test -Dtest=ClassName  # run a single test class

python3 scripts/load_test.py --total-users 10000  # stdlib-only load generator, see README for options
```

Kafka UI: http://localhost:8090. Service ports: notification-api 8080, notification-worker 8081, mock-notification-provider 8082, tracking-service 8083. Postman collections live in `postman/`, one per service — keep them current when adding endpoints.

## Architecture

Five-module Maven monorepo. The root `pom.xml` is a build aggregator only (`<packaging>pom</packaging>`, no `<parent>` relationship to the services) — each service module has its own `spring-boot-starter-parent` parent independently.

```
notification-api ──▶ notification-requests ──▶ notification-worker ──▶ mock-notification-provider
                                                        │  ▲                      │
                                            notification-retries                  ▼
                                                        │                delivery-events
                                                notification-dlq                 │
                                              (consumed + reprocessable          ▼
                                               via /api/dlq, same service) tracking-service
```

**Services never call each other directly.** All inter-service communication is via Kafka topics (JSON-serialized events, no Avro/Protobuf). `common` holds only the shared event DTOs (`NotificationRequestedEvent`, `DeliveryStatusEvent`) consumed by producer/consumer sides across modules — it is not a runnable service. Each service that owns a database (`notification-worker`, `tracking-service`) has its own Postgres container and its own Liquibase changelog (`src/main/resources/db/changelog/db.changelog-master.yaml` + numbered files under `changes/`); `notification-api` and `mock-notification-provider` are stateless.

### notification-worker internals

This is where most of the system's behavior lives. Within one Spring Boot process there are **three independent `@KafkaListener` consumer groups**:

- `NotificationRequestedListener` (group `notification-worker`, `batchListenerContainerFactory`) — consumes `notification-requests` in **batch mode** (`spring.kafka.consumer.max-poll-records`, `List<NotificationRequestedEvent>` listener signature). For each poll batch: filters out already-processed notification IDs via `IdempotencyService.tryMarkProcessed` (unique-constraint insert into `processed_notifications`, run in a `REQUIRES_NEW` transaction so one duplicate doesn't roll back the whole batch), then calls `MockProviderClient.sendBatch` once for the surviving batch. On failure, every event in the failed batch is individually published to the retry topic via `RetryPublisher`.
- `NotificationRetryListener` (group `notification-worker-retry`, `retryListenerContainerFactory`) — consumes `notification-retries` one message at a time, sleeps for an exponential backoff (`RetryPublisher.computeBackoff`, bounded by `initial-backoff`/`max-backoff`), retries the single send, and either requeues with an incremented retry count or — once `notification.worker.retry.max-retries` is exceeded — publishes to `notification-dlq`.
- `DeadLetterListener` (group `notification-worker-dlq`, reuses `retryListenerContainerFactory` since the payload is the same `NotificationRetryEvent` type — only the `groupId` passed to `@KafkaListener` differs, which overrides the factory's baked-in group id per Spring Kafka's `createConsumer(groupId, ...)` override) — consumes `notification-dlq` and upserts each dead-lettered notification into the `dead_letter_notifications` table. `DeadLetterController` exposes `GET /api/dlq` to list them and `POST /api/dlq/{notificationId}/reprocess` to replay one directly through `MockProviderClient.send` (bypassing the idempotency check and the `notification-requests` topic, since the ID was already claimed there), deleting the row on success. This stays a same-service REST endpoint, not a cross-service call — it does not violate the Kafka-only rule between services.

`RetryKafkaListenerConfig` builds the retry consumer's `ConsumerFactory` inline inside the `@Bean` method rather than exposing it as its own bean — Spring Boot's autoconfigured default `ConsumerFactory` backs off as soon as *any* `ConsumerFactory` bean is present regardless of generic type, and the primary listener's shared factory already has its JSON deserializer type pinned to `NotificationRequestedEvent` via properties, so the retry group (which deserializes `NotificationRetryEvent`) needs a fully independent factory. `DeadLetterListener` reuses this same factory rather than building a fourth one, since its payload type is identical. If you add a consumer group with a *different* value type, follow the original inline-factory pattern instead.

Provider calls go through `MockProviderClient`, which wraps the outbound `RestClient` call in the Resilience4j `RateLimiter` bean defined in `ProviderRateLimiterConfig` (`notification.provider.rate-limiter.*` properties) — this is the backpressure mechanism: when `mock-notification-provider`'s own rate limit is set lower than the worker's send rate, the provider returns 429s, the worker's calls queue behind the limiter, and consumer lag on `notification-requests` grows visibly in Kafka UI instead of errors cascading.

### mock-notification-provider

Simulates a real push provider. `ProviderRateLimiter` enforces `mock.provider.rate-limit.requests-per-second`, returning 429 above it — this is the lever for triggering the worker's backpressure handling. `mock.provider.simulated-failure.user-id` (default `invalid-token-user`) always gets rejected (422), which is the way to deterministically drive a notification through all retries into the DLQ. After accepting a send, `DeliveryEventPublisher` asynchronously emits a `SENT` event and then, after a randomized delay (`mock.provider.delivery.min/max-delay-ms`), a `DELIVERED` or `FAILED` event (`mock.provider.delivery.failure-rate` controls the split) to `delivery-events` — this simulates a real provider's async delivery callback.

### tracking-service

Pure read-side aggregator: `DeliveryEventListener` consumes `delivery-events` and upserts per-campaign sent/delivered/failed counters into `campaign_delivery_stats`; `CampaignStatsController` exposes `GET /api/campaigns/{campaignId}/stats`. No write path other than the Kafka consumer.

## Conventions

- Every DTO: `@JsonInclude(JsonInclude.Include.NON_NULL)` at class level, `@JsonProperty` on every field, no package declaration when generating standalone DTO snippets.
- Lombok (`@Data`/`@Value`/`@Builder`) for DTOs, entities, and other data classes — never hand-write getters/setters/constructors. Every module with such classes depends on `org.projectlombok:lombok` (`optional=true`, no explicit version).
- Kafka messages are JSON strings (`spring.json.add.type.headers=false` on producers, explicit `spring.json.value.default.type` on consumers) — not Avro/Protobuf, no type headers on the wire.
- PostgreSQL is the default for all query/schema examples.
- No shared database between services; no synchronous REST/gRPC between services — Kafka only. This is intentional and central to the project's learning goal, not an oversight to "fix."
