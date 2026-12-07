# Event-Driven Payment Processing Engine

A Spring Boot service that accepts payment requests over REST, stores them idempotently in PostgreSQL, and
processes them asynchronously through Apache Kafka. A **transactional outbox** guarantees that an accepted
payment can never be lost between the database and Kafka.

> Single Spring Boot module: the REST gateway (producer) and the processor (Kafka consumer) live in the
> same app. They only talk through Kafka, so they can be split into two deployables later.

## Architecture

```mermaid
flowchart LR
    subgraph CLT["Client & Load Testing"]
        K6[k6 Load Test]
        DBV[DB Verification]
    end

    subgraph SYS["com.event.payment"]
        PC[Payment Controller]
        PS[PaymentService]
        DB[(DataBase)]
        EB[OutboxRelay]
        OR[EventBroker]
        PP[Payment Processor]
        BANK[SimulatedBank Client]
        REC[Payment Reconciler]
    end

    subgraph OBS["Observability"]
        PROM[Prometheus]
        GRAF["Grafana (Dashboard)"]
    end

    K6 -- "API" --> PC
    PC --> PS
    PS -- "Write Tx" --> DB
    DB -- "Poll Outbox" --> EB
    EB --> OR
    OR --> PP
    PP --> BANK
    REC -- "Reconciler" --> BANK
    REC -- "Reconciler" --> DB
    DBV -.-> DB
    PP -. "Scrape Metrics" .-> PROM

    classDef svc fill:#1f3d3d,stroke:#4a8f8f,color:#fff
    classDef test fill:#5a3a10,stroke:#c98a2b,color:#fff
    classDef queue fill:#6b3a5a,stroke:#b06a95,color:#fff
    classDef relay fill:#8a5513,stroke:#d9923a,color:#fff
    classDef db fill:#2f4a7a,stroke:#6b8fcf,color:#fff
    classDef obs fill:#4a2a26,stroke:#9a5a50,color:#fff

    class PC,PS,PP,BANK svc
    class K6,DBV test
    class EB,REC queue
    class OR relay
    class DB db
    class PROM,GRAF obs
```

## Class level Diagram

```mermaid
classDiagram
  direction TB
  class PaymentController {
    +createPayment(key, request)
    +getPayment(id)
  }
  class PaymentService {
    +processPaymentRequest(key, request) Payment
    +findById(id) Payment
  }
  class PaymentWriter {
    +savePendingWithOutbox(key, hash, request) Payment
  }
  class OutboxRelay {
    +relay()
    +purgePublished()
  }
  class PaymentProcessor {
    +consumePaymentEvent(event)
  }
  class PaymentReconciler {
    +reconcile()
  }
  class PaymentMetrics {
    +submitted()
    +completed()
    +timeBankCall(call) T
  }
  class BankClient {
    <<interface>>
    +charge(key, amount) BankResult
  }
  class SimulatedBankClient {
    +invocationCount(key) int
  }
  class BankResult {
    <<record>>
    boolean approved
    String declineReason
    +approve() BankResult
    +decline(reason) BankResult
  }
  class BankUnavailableException {
    <<exception>>
  }
  class PaymentRepository {
    <<interface>>
    +markProcessing(id, now) int
    +markCompleted(id, now) int
    +markFailed(id, reason, now) int
    +releaseClaim(id) int
    +resetStaleProcessing(cutoff) int
    +findStalePending(cutoff, page) List
  }
  class OutboxRepository {
    <<interface>>
    +lockNextBatch(batchSize) List
    +countUnpublished() long
    +deletePublishedBefore(cutoff) int
  }
  class Payment {
    <<entity>>
    Long id
    String idempotencyKey
    String requestHash
    BigDecimal amount
    PaymentStatus status
  }
  class OutboxEvent {
    <<entity>>
    Long id
    Long paymentId
    LocalDateTime publishedAt
    int attempts
    +toEvent() PaymentEvent
  }
  class PaymentStatus {
    <<enumeration>>
    PENDING
    PROCESSING
    COMPLETED
    FAILED
  }
  class PaymentEvent {
    <<record>>
    Long paymentId
    String idempotencyKey
    BigDecimal amount
  }
  PaymentController --> PaymentService
  PaymentService --> PaymentWriter
  PaymentService --> PaymentRepository
  PaymentService --> PaymentMetrics
  PaymentWriter --> PaymentRepository
  PaymentWriter --> OutboxRepository
  OutboxRelay --> OutboxRepository
  OutboxRelay --> PaymentMetrics
  OutboxRelay ..> PaymentEvent : publishes
  PaymentProcessor --> PaymentRepository
  PaymentProcessor --> BankClient
  PaymentProcessor --> PaymentMetrics
  PaymentProcessor ..> PaymentEvent : consumes
  PaymentReconciler --> PaymentRepository
  PaymentReconciler --> OutboxRepository
  BankClient <|.. SimulatedBankClient
  BankClient ..> BankResult : returns
  BankClient ..> BankUnavailableException : throws
  PaymentRepository ..> Payment : manages
  OutboxRepository ..> OutboxEvent : manages
  Payment --> PaymentStatus
  OutboxEvent ..> PaymentEvent : toEvent
```
## Flow

1. `POST /api/v1/payments` validates the request and the `Idempotency-Key` header.
2. In **one database transaction** the payment is saved as `PENDING` *and* an `outbox_events` row is written.
   The unique constraint on the key is the DB-level idempotency guarantee. Client gets `202 Accepted`.
3. `OutboxRelay` reads unpublished outbox rows, publishes them to `payment-events`, and marks a row published
   only after Kafka has acknowledged it.
4. The consumer **claims** the payment with an atomic `UPDATE ... WHERE status='PENDING'` (-> `PROCESSING`).
   Only one consumer can win the claim, so duplicate events never cause a second bank call.
5. The bank is called with the idempotency key. The result moves the payment to `COMPLETED` or `FAILED`.
   If the bank is unreachable, the claim is released (-> `PENDING`) and the message is retried.
6. `GET /api/v1/payments/{id}` returns the current status.

## Failure scenarios

What each failure does, and how the system recovers. The ones marked **tested** have a Testcontainers
integration test (`PaymentFlowIntegrationTest`) against real PostgreSQL and Kafka.

| What goes wrong | What happens | Recovery |
|---|---|---|
| App crashes right after the DB commit | The outbox row was committed with the payment, so the event still exists | Relay publishes it after restart. Nothing is lost |
| **Kafka is down** | API still returns `202`; outbox backlog grows (visible on the dashboard) | Relay delivers once Kafka is back (**tested**) |
| Relay publishes, then dies before marking the row | Event is sent a second time | Consumer's atomic claim ignores the duplicate |
| Same event delivered many times | Claim returns 0 for all but the first | Bank is called exactly once (**tested**) |
| **Two identical requests at the same instant** | Unique constraint: one insert wins, the rest replay the winner | One payment, one outbox row, one bank call (**tested** with 16 threads) |
| Same key, different body | `422 Unprocessable Entity` | Client error, nothing stored |
| Consumer dies after claiming | Payment stuck in `PROCESSING` | Reconciler resets it after 5 min and re-queues it |
| Consumer dies after the bank charged, before marking | Same as above; the retry calls the bank again | Bank de-duplicates on the idempotency key and returns the stored decision |
| Bank temporarily unavailable | Claim released immediately, message retried 3x (1s apart) | Then parked on the DLT; reconciler re-queues the payment after 60s |
| Poison message (bad JSON, unknown payment id) | Retried 3x, then parked on `payment-events.DLT` | Inspect the DLT; partition is not blocked |
| Several app instances | Relay uses `FOR UPDATE SKIP LOCKED`, so each instance takes a different batch | No duplicate sends, no blocking. Reconciler is idempotent |

### Idempotency behaviour

| Situation | Result |
|---|---|
| New key | `202`, payment saved + outbox row written |
| Same key, same body | `202`, the original payment is returned (no new charge) |
| Same key, different body | `422 Unprocessable Entity` |
| Invalid key / same source & destination / bad amount | `400` |

## Design decisions

- **Outbox instead of "publish after commit".** Publishing straight after the commit leaves a gap: a crash in
  between loses the event, and the old design papered over that with a polling reconciler. The outbox closes
  the gap by construction. Delivery is *at least once*; the idempotent consumer turns that into an
  *exactly-once effect*. (Alternative: CDC with Debezium, which removes the polling delay but adds infrastructure.)
- **Atomic claim instead of a distributed lock.** A conditional `UPDATE ... WHERE status='PENDING'` is the
  lock. It needs no extra system and survives crashes (the reconciler hands back stale claims).
- **`SKIP LOCKED` for the relay.** Several instances can run safely and in parallel without a leader election.
- **`PaymentWriter` is its own bean.** A unique-key violation aborts a Postgres transaction, so it has to be
  caught *outside* it, and `@Transactional` does not apply on self-invocation.
- **Flyway owns the schema**, Hibernate only validates it (`ddl-auto=validate`).
- **Bank-side idempotency.** Our claim stops duplicate *events*, but only a bank that de-duplicates on the key
  protects against a crash between "charged" and "marked". `BankClient` takes the key for that reason.

## Tech stack

Java 17, Spring Boot 4.x, Spring Data JPA, Spring for Apache Kafka 4 (Jackson 3 serializers), PostgreSQL 15,
Flyway, Kafka (KRaft, no Zookeeper), Micrometer + Prometheus + Grafana, Docker Compose, JUnit 5 + Mockito,
Testcontainers, Awaitility, k6, GitHub Actions.

## Getting started

```bash
docker compose up -d              # Postgres :5432, Kafka :9092, Prometheus :9090, Grafana :3000
./mvnw spring-boot:run            # app on http://localhost:8080
```

Or run the app in Docker too: `docker compose --profile app up -d --build`.

Config is read from environment variables with local-dev defaults that match `docker-compose.yml`:
`DB_URL`, `DB_USER`, `DB_PASSWORD`, `KAFKA_BOOTSTRAP`, `DDL_AUTO`. Never commit real credentials.

```bash
curl -i -X POST http://localhost:8080/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-12345" \
  -d '{"sourceAccount":"ACC-9999","destinationAccount":"ACC-1111","amount":250.50}'
# HTTP/1.1 202  {"paymentId":1,"status":"PENDING", ...}

curl http://localhost:8080/api/v1/payments/1     # -> COMPLETED after ~50ms
```

Re-sending the exact same request returns `202` with the **same** `paymentId`; changing the amount under the
same key returns `422`.

**Upgrading an existing local database** (created by the old `ddl-auto=update` setup): nothing to do. Flyway
baselines it at V1 and only adds the outbox table. If you prefer a clean start: `docker compose down -v`.

## Observability

Open **Grafana at http://localhost:3000** (no login needed; the *Payment Engine* dashboard is the home page).

| Panel | What it tells you |
|---|---|
| Accepted payments/s, p95 accept latency | API throughput and speed |
| Outbox backlog | Events saved but not yet in Kafka. Near 0 normally; climbs during a Kafka outage, then drains |
| Payments by status | Spot a stuck consumer: PENDING or PROCESSING keeps growing |
| Processing outcomes | completed / declined / idempotent replays / bank unavailable / dead-lettered per second |
| Bank call latency, DB pool, JVM heap | Where the bottleneck is under load |

Raw metrics: `http://localhost:8080/actuator/prometheus`. Health: `/actuator/health`.

To watch the recovery paths live, start the app with a flaky bank and freeze Kafka while sending load:

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments=--payment.bank.transient-failure-rate=0.2
docker pause payment_kafka      # outbox backlog climbs; the API keeps answering 202
docker unpause payment_kafka    # backlog drains, payments complete
```

## Tests

```bash
./mvnw test        # unit tests + integration tests
```

- **Unit tests** (no Docker): service, processor, outbox relay, reconciler, bank client, controller.
- **Integration tests** (`PaymentFlowIntegrationTest`): real PostgreSQL + Kafka via Testcontainers. Covers the
  happy path, declines, duplicate events, a 16-thread same-key race, and a Kafka outage (the broker container
  is frozen with `docker pause`). They need Docker and are skipped automatically without it.

## Load test

Needs [k6](https://k6.io), the app running, and `docker compose up -d`:

```bash
./load-test/run.sh
```

It ramps to 600 new payments/s while a retry storm hammers duplicate keys, then runs `load-test/verify.sql`
to check the database: no duplicate keys, nothing stuck, every payment has its outbox row. The k6 results
table is written to `load-test/results/summary.md`.

**Results: not yet measured.** Run the script on your machine and paste the table here. Report only what k6
prints, together with your hardware (CPU, RAM) and the date.

| Metric | Value |
|---|---|
| Sustained throughput | _fill in from summary.md_ |
| p95 / p99 accept latency | _fill in_ |
| Duplicate keys / stuck payments (verify.sql) | _fill in_ |

## Known limitations / next steps

- **No money actually moves.** Accounts are plain strings; there are no balances or double-entry ledger.
- No authentication, and payment IDs are sequential. Add auth, ownership checks and UUIDs before exposing it.
- The bank is simulated (in-memory, unbounded). A real integration needs the idempotency key sent downstream.
- No circuit breaker or rate limiting yet; no merchant webhooks.
- The relay polls (default every 500 ms), so publish latency is up to one poll interval.
- Single-broker Kafka and `replicas(1)` topics: fine for development, not for production.
- Kafka consumer lag is not on the dashboard yet (the outbox backlog and payments-by-status panels cover the gap).
