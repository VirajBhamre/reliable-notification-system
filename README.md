# Reliable Notification System

A small **distributed, event-driven notification platform** that accepts Email and SMS requests over HTTP, buffers work in **RabbitMQ**, and processes it asynchronously with **batch-oriented workers** that talk to **mock third-party providers** and persist outcomes in **PostgreSQL**. The design prioritizes **throughput**, **controlled concurrency**, **explicit retries**, and **realistic failure behavior** for learning and load experiments.

Repository: [github.com/VirajBhamre/reliable-notification-system](https://github.com/VirajBhamre/reliable-notification-system)

---

## What this project is

- **API service** (Spring Boot): validates input, assigns a `notificationId`, publishes a JSON message to RabbitMQ, returns **202 Accepted**. It does **not** write to PostgreSQL on the hot path.
- **Worker services** (Spring Boot, twelve containers in Compose): **nine** consumers on `email.main`, **three** on `sms.main`. Each consumer uses **manual acknowledgements**, **prefetch 400**, and **batched delivery**; inside a batch, work is fanned out to a **fixed pool of 40 threads** that call the mock HTTP APIs.
- **Mock delivery service**: two JVM replicas per channel behind **NGINX `least_conn`** (`mock-email-lb`, `mock-sms-lb`); each instance adds **10–50 ms** random latency per request, a **random ~5–8%** failure probability per request, and a mix of **temporary** vs **permanent** error codes.
- **PostgreSQL**: source of truth for status, retry count, and failure reasons. **Idempotency** is enforced with `notification_id` as the primary key.
- **NGINX**: reverse proxy in front of the API (single upstream in the default Compose file; ready to extend for more API replicas).
- **RabbitMQ**: durable **direct** exchange `notifications.direct`, main/retry/DLQ queues per channel, **TTL + dead-letter** routing for delayed retries.

---

## Why it exists

Typical notification backends must stay responsive under spikes while downstream email/SMS vendors are slow and unreliable. This repository models that tension deliberately:

- The API stays **fast and stateless** by only enqueueing.
- Workers amortize **DB and broker overhead** with **batch prefetch** and **bulk status updates** for successes.
- Retries are **queue-driven** (TTL + DLX), not ad-hoc timers in application threads, which keeps backoff and redelivery closer to how many production systems behave.

---

## Architecture

### System diagram

```mermaid
flowchart LR
  C[Clients / k6 / curl]
  N[NGINX]
  A[API Service]
  R[(RabbitMQ)]
  We[Email workers x3]
  Ws[SMS workers x3]
  Me[Mock email]
  Ms[Mock SMS]
  P[(PostgreSQL)]

  C --> N --> A --> R
  R --> We --> Me
  R --> Ws --> Ms
  We --> P
  Ws --> P
```

### Message and control flow

```mermaid
sequenceDiagram
  participant Client
  participant API
  participant MQ as RabbitMQ
  participant W as Worker
  participant M as Mock provider
  participant DB as PostgreSQL

  Client->>API: POST /api/notifications
  API->>API: UUID notificationId
  API->>MQ: publish to email.main / sms.main
  API-->>Client: 202 Accepted + id

  MQ->>W: batch prefetch (up to 400)
  loop each message in batch
    W->>DB: upsert PROCESSING
    W->>M: HTTP send
    M-->>W: success / TEMP / PERM
  end
  W->>DB: bulk SENT for successes
  W->>MQ: ACK successes
  alt temporary failure and retries left
    W->>DB: increment retry, RETRYING
    W->>MQ: publish to *.retry with TTL
  else permanent or max retries
    W->>DB: FINAL_FAILED
    W->>MQ: publish to *.dlq
    W->>MQ: ACK original
  end
```

### Queue topology (simplified)

```mermaid
flowchart TB
  X[notifications.direct]
  Em[email.main]
  Er[email.retry]
  Ed[email.dlq]
  Sm[sms.main]
  Sr[sms.retry]
  Sd[sms.dlq]

  X --> Em
  X --> Sm
  Er -->|"TTL expires → DLX"| X
  Sr -->|"TTL expires → DLX"| X
```

- **Main queues** are bound to `notifications.direct` with routing keys `email` and `sms`.
- **Retry queues** are not bound to the exchange for normal publishing; workers publish **directly to the queue name** with a **per-message expiration**. When TTL fires, RabbitMQ **dead-letters** back to `notifications.direct` with the same routing key, so messages re-enter **`email.main` / `sms.main`** after the delay.
- **DLQs** receive copies of permanently failed (or exhausted) notifications for inspection; the worker **ACKs** the original main-queue delivery after routing to retry/DLQ to avoid requeue storms.

---

## How it works (implementation notes)

| Stage | Behavior |
|--------|----------|
| Accept | `POST /api/notifications` with `channel`, `recipient`, optional `body`. OpenAPI / Swagger is exposed through NGINX. |
| Publish | JSON envelope to `notifications.direct` with routing key `email` or `sms`. |
| Consume | `SimpleRabbitListenerContainerFactory`: **manual ACK**, **prefetch 400**, **consumer batch enabled**, **single concurrent consumer** per worker process (batch is the main unit of work). |
| Parallelism | `Executors.newFixedThreadPool(40)` processes messages inside one prefetched batch. |
| DB write path | **Bulk** `INSERT ... ON CONFLICT DO UPDATE` sets `PROCESSING` for the whole prefetched batch; successes use **`UPDATE ... WHERE notification_id IN (...)`**; retries and terminal states use targeted updates. |
| Retry | On temporary failure, worker checks **retry count in DB** against `notification.retry.max-attempts` (default **8**). Backoff: `ttlBaseMs * 2^(retry-1)` capped at **300_000 ms**, implemented as message **expiration** on the way into `*.retry`. |
| Classify | HTTP **5xx** and I/O errors → **temporary**; **4xx** and mock codes `PERM` / `INVALID` → **permanent**; mock `TEMP` → **temporary**. Malformed JSON → **permanent** (`invalid-payload`). |

Default ports from `docker-compose.yml`:

| Service | URL / port |
|---------|------------|
| HTTP (API + Swagger) | [http://localhost:80](http://localhost:80) — Swagger UI: [http://localhost:80/swagger-ui.html](http://localhost:80/swagger-ui.html) |
| OpenAPI JSON | [http://localhost:80/v3/api-docs](http://localhost:80/v3/api-docs) |
| PostgreSQL | `localhost:5432` (user/db/password `app` / `notifications` / `app`) |
| RabbitMQ AMQP | `localhost:5672` |
| RabbitMQ management UI | [http://localhost:15672](http://localhost:15672) — user **`app`**, password **`app`** (matches Compose and broker definitions import) |

---

## Tradeoffs

| Choice | Upside | Downside |
|--------|--------|-----------|
| API does not persist immediately | Lowest latency under burst; no DB contention on ingress | Clients cannot query status by ID until a worker has touched the row; you need **out-of-band** correlation or a separate “registration” API if that is a hard product requirement. |
| Batch + thread pool | Good intra-batch parallelism; fewer round trips for ACK + bulk `SENT` | Large batches increase **memory** per consumer and widen the window where a crash could duplicate work (**at-least-once** semantics). |
| Manual ACK after side effects | Avoids losing messages that were processed but not ACKed yet | If the process dies **after** external send but **before** ACK/DB update, vendors may see duplicates—mitigated by idempotent provider APIs in real life. |
| Rabbit TTL retries | Simple, broker-native delay curves; no in-app scheduler fleet | TTL precision and queue depth affect latency under overload; **clock skew** is less of an issue than with DB timers but **queue buildup** is the new bottleneck story. |
| Six independent worker JVMs | Horizontal scale story is clear | More baseline **RAM** and threads than one fat consumer. |

---

## Failure scenarios (what happens)

| Scenario | Expected system behavior |
|----------|---------------------------|
| Mock returns temporary error | Row moves to `RETRYING`, `retry_count` increments, message republished to `*.retry` with backoff TTL, original delivery **ACKed**. |
| Mock returns permanent error | `FINAL_FAILED` in DB, payload sent to `*.dlq`, original **ACKed**. |
| HTTP 5xx from mock | Treated as **temporary** (same as transient mock code). |
| HTTP 4xx | **Permanent** — likely bad client/provider contract. |
| Network timeout / I/O to mock | **Temporary** — worker will retry until max attempts. |
| Retry budget exceeded | Treated like permanent: `FINAL_FAILED` + DLQ. |
| Invalid JSON on the bus | **Permanent** path (`invalid-payload`); poison messages should not infinite-loop the main consumer. |
| PostgreSQL temporarily down | Worker processing fails; messages are **not ACKed** and will be **redelivered** when DB recovers (**at-least-once**). |
| Duplicate `notification_id` | Upsert path on `PROCESSING` keeps the row stable; bulk `SENT` is safe to repeat from a data perspective, though operational duplicates on the wire should still be monitored. |

---

## Prerequisites

- **Docker** and **Docker Compose** (v2 plugin recommended)
- **JDK 21** and **Maven** (only if you build modules on the host without Compose)

---

## Setup (Docker Compose)

From the repository root:

```bash
docker compose up --build
```

Wait until health checks pass (Postgres, RabbitMQ, mocks, API, then NGINX). First startup builds three images: `api-service`, `worker-service`, and `mock-delivery-service`.

### Smoke test

```bash
curl -sS -X POST http://localhost/api/notifications \
  -H 'Content-Type: application/json' \
  -d '{"channel":"EMAIL","recipient":"user@example.com","body":"hello"}'
```

Expect **202** and a JSON body containing `notificationId`. Inspect RabbitMQ queues and the `notifications` table to observe state transitions.

### Stop

```bash
docker compose down
```

Optional volume cleanup (if you introduce named volumes later): `docker compose down -v`.

---

## Configuration highlights

| Area | Where to look |
|------|----------------|
| Worker prefetch / batch listener | `worker-service` `RabbitConfig` (`prefetchCount(400)`, manual ACK, batch listener) |
| Thread pool size | `ProcessingConfig` (**40** threads) |
| Retry policy | `application.yaml` → `notification.retry.max-attempts`, `notification.retry.ttl-base-ms` |
| Mock failure rate | `mock-delivery-service` `DeliveryController`: **~5–8%** random per request (no env knob) |
| Mock load balancing | `infra/mock-lb/*.conf` + `infra/mock-lb/Dockerfile`; workers call `mock-*-lb:8080` |
| Broker topology | `infra/rabbitmq/definitions.json` |
| Schema | `infra/postgres/init.sql` |

---

## Observability

Spring Boot **Actuator** exposes **health** and **Prometheus** metrics on each service (`management.endpoints.web.exposure.include: health,prometheus`). In the default Compose file, worker and API ports are mostly internal; expose them if you want to scrape from the host or add Prometheus/Grafana services.

Useful operational views:

- RabbitMQ **queue depth** (main / retry / DLQ) in the management UI.
- Application logs (set `logging.level.root` higher temporarily if debugging).

---

## Load testing

The original design targets **[k6](https://k6.io/)** for burst and soak scenarios. Scripts are not checked in yet; add a `loadtests/` directory with scenarios for **1k–10k RPS bursts**, **retry storms**, and **worker scaling** comparisons when you wire them up.

---

## Repository layout

```
notification-system/
├── api-service/              # HTTP ingress, RabbitMQ publisher
├── worker-service/           # Batch consumers, DB + mock integration
├── mock-delivery-service/    # Latency + failure simulation
├── infra/
│   ├── nginx/                # Reverse proxy config
│   ├── rabbitmq/             # Broker config + definitions
│   └── postgres/             # DDL bootstrap
└── docker-compose.yml        # Full stack wiring
```

---

## License

No license file is bundled in this repository yet. Add a `LICENSE` of your choice before redistributing.
