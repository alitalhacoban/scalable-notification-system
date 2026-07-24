# CLAUDE.local.md — scalable-notification-system

This file guides Claude Code through building this project. It is a **learning project**, not a production system — the goal is to deeply understand how a notification pipeline stays stable as load grows (1K → 1M+ users), by hands-on implementing queue-based decoupling, worker autoscaling, rate limiting, idempotency, batching, retries, and delivery tracking.

Read this file in full before starting any phase. Work phase by phase, in order. Do not skip ahead or build multiple services in parallel — each phase should be runnable and testable before moving to the next.

---

## 1. Goal

Simulate: "Marketing wants to send 1 million push notifications instantly on Black Friday, without overwhelming the servers." Build a small multi-service system that demonstrates the full set of patterns used to solve this in real systems, and prove each pattern's effect with a real, observable test scenario (e.g. artificially rate-limiting the mock provider and watching the queue absorb the backlog).

## 2. Tech stack

- Java 21, Spring Boot 3.x
- Spring Kafka (Apache Kafka via Docker, KRaft mode — no Zookeeper)
- PostgreSQL (one instance per service, each in its own Docker container)
- Liquibase for schema migrations (one changelog per service)
- Spring Data JPA
- Resilience4j (rate limiting on the worker side)
- Docker Compose for local orchestration (includes Kafka UI for topic/message inspection)
- Postman collection per service, kept up to date as endpoints are added

## 3. Repository structure

Multi-module Maven monorepo (root aggregator `pom.xml` with `<packaging>pom</packaging>` and a `<modules>` list), matching the same style as the existing Saga Orchestration Sample project. Each service module keeps `spring-boot-starter-parent` as its own Maven `<parent>` — the root pom is a build aggregator only, not a parent POM:

```
scalable-notification-system/
├── common/                      # shared event/DTO classes only — not a runnable service
├── notification-api/
├── notification-worker/
├── mock-notification-provider/
├── tracking-service/
├── docker-compose.yml           # Kafka, Kafka UI, 3x Postgres, all 4 services
├── postman/                     # one collection per service
└── README.md
```

`common` contains only the Kafka event payload classes shared across services (e.g. `NotificationRequestedEvent`, `DeliveryStatusEvent`). Services never call each other directly via REST or gRPC — all inter-service communication happens through Kafka topics only. This constraint is intentional and central to the learning goal: do not add synchronous inter-service HTTP/gRPC calls anywhere in this system.

## 4. Services

### 4.1 `notification-api`
Thin entry point. Accepts a notification request (single user or campaign), validates it, and publishes a `NotificationRequestedEvent` to the `notification-requests` topic. No business logic beyond validation and publishing. No downstream calls.

### 4.2 `notification-worker`
The core of the system. Consumes `notification-requests`.
- **Idempotency**: before sending, insert the notification ID into a `processed_notifications` table with a unique constraint. If the insert fails (duplicate), skip — already processed.
- **Rate limiting**: Resilience4j RateLimiter guarding the call rate to `mock-notification-provider`, configurable via properties.
- **Batching**: group notifications before calling the provider's batch endpoint instead of one call per notification.
- **Retry + DLQ**: on failure, republish to a `notification-retries` topic with an incrementing retry count. After N retries (configurable, default 5), publish to `notification-dlq` instead of retrying further. Implement this as a second `@KafkaListener` consumer group within the same service — do not build a separate retry service.
- Has its own Postgres database.

### 4.3 `mock-notification-provider`
Simulates a real push provider (stands in for Firebase). Exposes:
- A single-send endpoint and a batch-send endpoint.
- A configurable rate limit (e.g. return HTTP 429 above N requests/sec) — this is what lets you actually trigger and observe the worker's backpressure handling.
- After accepting a request, asynchronously publishes a `DeliveryStatusEvent` (sent/delivered/failed) to the `delivery-events` topic, simulating a real provider's delivery callback.

### 4.4 `tracking-service`
Consumes `delivery-events` and persists sent/delivered/failed counts per campaign into its own Postgres database. Exposes a simple read endpoint to query campaign delivery stats. No write path other than the consumer.

## 5. Kafka topics

| Topic | Producer | Consumer |
|---|---|---|
| `notification-requests` | notification-api | notification-worker |
| `notification-retries` | notification-worker | notification-worker |
| `notification-dlq` | notification-worker | (none yet — inspect manually via Kafka UI) |
| `delivery-events` | mock-notification-provider | tracking-service |

## 6. Conventions to follow throughout

- Every DTO class: `@JsonInclude(JsonInclude.Include.NON_NULL)` at class level, `@JsonProperty` on every field. Omit package declarations when generating DTO code.
- Use Lombok for DTOs, entities, and other data classes — `@Data` for mutable classes, `@Value` for immutable ones (plus `@Builder`/`@AllArgsConstructor` where useful). Never write getters/setters/constructors by hand when Lombok can generate them. Every module that declares such classes needs the `org.projectlombok:lombok` dependency (`optional=true`, no explicit version — resolved via `spring-boot-starter-parent`'s dependency management).
- **Local build environment note**: this machine's default `mvn` resolves to JDK 25 (via `/usr/libexec/java_home`), but Lombok 1.18.46 doesn't support JDK 25's javac internals — annotation processing silently produces no getters/setters/etc. under it (confirmed: neither `--add-opens` flags nor forked compilation fix it). Always build/run Maven with `JAVA_HOME` pointed at a Lombok-compatible JDK, e.g.: `export JAVA_HOME=/Users/coban/Library/Java/JavaVirtualMachines/corretto-21.0.11/Contents/Home` before any `mvn` command (matches the project's Java 21 target anyway).
- PostgreSQL is the default for all query/schema examples unless stated otherwise.
- Kafka messages are sent as JSON strings, not Avro/Protobuf.
- Keep the Postman collection for each service current as endpoints are added — do not let it drift.
- Each service's docker-compose entry gets its own Postgres container and its own Liquibase changelog — no shared database across services.

## 7. Build phases (work through in this order)

**Phase 0 — Skeleton**
Set up the Gradle multi-module structure, `common` module with empty event classes, and a `docker-compose.yml` with just Kafka + Kafka UI running. Confirm Kafka UI is reachable and topics can be created manually.

**Phase 1 — Naive path (no queue)**
Build `notification-api` with a synchronous endpoint that directly calls a stubbed provider in a loop, to feel the naive approach the article warns against. This is throwaway/demo code — do not carry it into later phases. Confirm it's slow/blocking for a few hundred fake users.

**Phase 2 — Decouple with Kafka**
Turn `notification-api` into a real producer publishing to `notification-requests`. Build the first version of `notification-worker` as a plain consumer with no rate limiting yet — just logs what it would send. Confirm messages flow end to end via Kafka UI.

**Phase 3 — Mock provider + real sending**
Build `mock-notification-provider` with a basic (non-rate-limited) send endpoint. Wire `notification-worker` to call it for each message. Confirm the full happy path works.

**Phase 4 — Idempotency**
Add the `processed_notifications` table and unique-constraint check in `notification-worker`. Manually redeliver a message (or force a duplicate) and confirm it's skipped, not double-sent.

**Phase 5 — Rate limiting + backpressure**
Add the configurable rate limit to `mock-notification-provider`. Add Resilience4j rate limiting in `notification-worker`. Flood the system with far more messages than the rate limit allows and observe the queue backlog grow safely in Kafka UI instead of errors cascading.

**Phase 6 — Batching**
Add a batch-send endpoint to `mock-notification-provider` and have `notification-worker` accumulate messages into batches before sending. Compare request counts before/after.

**Phase 7 — Retry + DLQ**
Add the retry topic and consumer group in `notification-worker`, with retry count tracking and exponential backoff. Route to `notification-dlq` after the max retry count. Force a permanent failure (e.g. invalid token) and confirm it lands in the DLQ after the expected number of retries.

**Phase 8 — Delivery tracking**
Add `delivery-events` publishing from `mock-notification-provider` and build `tracking-service` to consume it and expose campaign stats.

**Phase 9 — Load test & observe**
Write a simple load-generation script (or Postman runner) that simulates a large campaign (start with 10K, then try higher). Observe queue depth, rate limiting kicking in, and DLQ growth in Kafka UI while it runs. This is the phase that proves the system's actual point.

## 8. What to explicitly avoid

- No direct REST/gRPC calls between `notification-api`, `notification-worker`, `mock-notification-provider`, and `tracking-service`. Kafka only.
- No shared database between services.
- No production concerns (auth, TLS, real push provider integration) — this is a learning sandbox, keep it focused on the queueing/scalability patterns.
- Don't build worker autoscaling infrastructure (e.g. real Kubernetes HPA) — the point is to understand the *pattern* (scale workers based on queue depth), not to operate a cluster. A note in the README describing how this would map to k8s HPA is enough.
