# Idempotent Webhook Event Processing

Payment gateways (Stripe, Razorpay) deliver webhooks **at least once**. Timeouts and retries mean
the same event can arrive several times, sometimes simultaneously, sometimes out of order. A naive
backend would charge, ship or refund twice.

This system turns at-least-once delivery into an **exactly-once effect**: every event changes
business state once, and only once, under duplicates, concurrency, reordering, crashes and
infrastructure failures.

**Results** (50,000 signed webhooks, 30% duplicates, 3 runs):

| | |
|---|---|
| Orders processed more than once | **0** in every run |
| Unique events applied | 35,008 / 35,008 in every run |
| Duplicates blocked | 14,992 / 14,992 in every run |
| Ingestion p99 | **58–76 ms** at 2,700–3,100 req/s (4-vCPU shared sandbox; details below) |
| Full topic replay (238,057 records from offset 0) | 0 orders changed |
| Tests | 94 (unit, Testcontainers integration, black-box end-to-end) |

Java 21 · Spring Boot 3.5 · Kafka 3.9 (KRaft) · PostgreSQL 16 · Redis 7.4 + Redisson · Flyway ·
Testcontainers · Micrometer/Prometheus/Grafana · k6 · Docker Compose

---

## Contents

1. [Architecture](#architecture)
2. [Why three layers?](#why-three-layers)
3. [Failure scenarios and how each is handled](#failure-scenarios-and-how-each-is-handled)
4. [Order state machine](#order-state-machine)
5. [How to run](#how-to-run)
6. [Load test results](#load-test-results)
7. [Observability](#observability)
8. [Testing](#testing)
9. [Design decisions (interview Q&A)](#design-decisions-interview-qa)
10. [Limitations and next steps](#limitations-and-next-steps)
11. [Project structure and configuration](#project-structure-and-configuration)

---

## Architecture

```mermaid
flowchart LR
    GW["mock-gateway :8082<br/>signed webhooks<br/>+ fault injection"] -->|"POST /webhooks/payments<br/>X-Webhook-Signature"| ING
    subgraph ING["webhook-ingestion :8080 (stateless)"]
        direction TB
        V1["1. verify HMAC (401)"] --> V2["2. validate (400)"] --> V3["3. publish, key = paymentId<br/>wait for acks=all"] --> V4["4. 200 OK<br/>(503 if Kafka is down)"]
    end
    ING --> T1[("payment-events<br/>6 partitions")]
    T1 --> PROC
    subgraph PROC["event-processor :8081"]
        direction TB
        L1["L1 Redis event:{eventId}<br/>PROCESSING (claim) → DONE"] --> L2["L2 Redisson lock<br/>lock:payment:{paymentId}"] --> L3["L3 ONE Postgres transaction<br/>processed_events + orders + outbox_events"]
    end
    PROC <--> R[("Redis")]
    PROC <--> PG[("PostgreSQL")]
    PROC -->|"retries exhausted /<br/>non-retryable"| DLT[("payment-events.DLT")]
    DLT --> DLQC["DLT consumer"] --> PG
    PG -->|"outbox relay<br/>SKIP LOCKED"| T2[("order-events")]
    OPS(["operator"]) -->|"POST /admin/dlq/{id}/replay"| PROC
    PROM["Prometheus"] -.->|scrape| ING & PROC & GW
    PROM -.-> GRAF["Grafana"]
```

**One event's path through the processor:**

```mermaid
sequenceDiagram
    autonumber
    participant K as Kafka (payment-events)
    participant P as Processor
    participant R as Redis
    participant DB as PostgreSQL
    K->>P: record (key = paymentId)
    P->>R: SET event:{eventId} PROCESSING NX EX 60
    alt key is DONE
        P-->>K: ack (DUPLICATE, Layer 1)
    else claimed, or PROCESSING (in flight / owner crashed)
        P->>R: tryLock(lock:payment:{paymentId}, wait 5s, lease 30s)
        Note over P,R: not our claim? re-check: DONE now means DUPLICATE without touching the DB
        P->>DB: BEGIN
        P->>DB: INSERT order ... ON CONFLICT DO NOTHING, then SELECT ... FOR UPDATE
        Note over P: state machine: APPLY / PREMATURE / ALREADY_APPLIED / INVALID
        P->>DB: INSERT processed_events ... ON CONFLICT DO NOTHING
        P->>DB: UPDATE orders (version+1), INSERT outbox_events
        P->>DB: COMMIT
        P->>R: SET event:{eventId} DONE EX 86400
        P->>DB: retry this payment's parked events
        P->>R: unlock
        P-->>K: ack (APPLIED)
    end
    Note over P,R: on an exception after our claim: DEL event:{eventId}, no ack, Kafka retries
```

| Module | Role |
|---|---|
| `common` | Shared contract: `PaymentWebhookEvent`, `EventType`, `WebhookSignature` (HMAC). A plain library, so signer and verifier can never drift apart. |
| `mock-gateway` | Simulates Stripe/Razorpay: lifecycles per payment, delayed duplicates, reordering, concurrent bursts, retries with jittered backoff. |
| `webhook-ingestion` | Thin and stateless: authenticate, validate, hand off to Kafka, answer fast. No DB, no Redis, no business logic. |
| `event-processor` | Idempotent consumer, state machine, parking, retries/DLT, DLQ admin API, transactional outbox. Owns the schema (Flyway). |
| `e2e-tests` | Black-box tests: runs the real service jars in containers. |

---

## Why three layers?

Each layer is there for a reason the others cannot cover:

| Layer | Mechanism | What it buys | Why it is not enough alone |
|---|---|---|---|
| **L1** fast path | Redis key per event with two states: `SET event:{id} PROCESSING NX EX 60` to claim, `SET event:{id} DONE EX 86400` after the commit. **Only DONE short-circuits.** | Drops most duplicates in about 1 ms, **before** they take a lock, a DB connection or a row lock. In each 50k run, all 14,992 duplicates stopped here and never touched Postgres. | Keys expire; Redis can be flushed, fail over and lose writes, or be down. |
| **L2** concurrency | Redisson lock per `paymentId`, with a lease | Serialises all work on one payment across threads and instances, so contention waits in Redis instead of piling up on Postgres row locks. | A lease can expire mid-processing (GC pause), and a Redis lock is not a fencing token, so two workers *can* overlap. |
| **L3** source of truth | One Postgres transaction: PK on `processed_events.event_id` + `SELECT ... FOR UPDATE` on the order + `@Version`, committed atomically with the state change and the outbox row | **The guarantee.** A duplicate can never commit twice, whatever happened to L1 or L2. | Nothing; it is correct alone (a test proves 50 concurrent duplicates with L1 and L2 disabled). It is just the most expensive place to discover a duplicate. |

**A deliberate deviation from the brief.** The brief specified `SET event:{eventId} NX EX 86400`
before processing. With one state, the key means "seen", not "done". If a worker is killed
(`kill -9`, OOM, node loss) after the `SET` but before its DB commit, Kafka redelivers the record
(the offset was never committed), the redelivery finds the key, and it is acked as a duplicate: **the
event is silently lost**. Deleting the key in a `catch` block cannot help, because a killed process
runs no `catch` block. This was a real bug in this project, found while writing the failure table
below, and reproduced by a test before it was fixed. With two states, a `PROCESSING` key means "in
flight, or its owner died". That copy is not dropped: it waits for the lock and Layer 3 decides,
re-checking Redis first so copies that waited for a live owner still stop at `DONE`.

**Redis is an accelerator, not the source of truth.** If Redis is unavailable, L1 fails open and L2
runs without the lock (both counted in `redis_degraded_total`); L3 still guarantees correctness at
lower throughput.

Two experiments make this concrete:
- **Redis flushed, then 3,000 already-processed webhooks re-sent:** the DB layer blocked exactly
  2,127 (the number of unique events in the batch); Redis caught the other 873 copies once it had
  re-learned them. Order updates: **0**.
- **Consumer group reset to offset 0, whole topic re-consumed** (what an accidental offset reset
  does): 238,057 records in 174 s. All 238,054 valid ones were duplicates (159,127 stopped by the DB
  layer, because Redis had been flushed; 78,927 by Redis). No order, version or outbox row changed.
  The 3 poison records were dead-lettered again, but the DLQ table still has 3 rows (unique on the
  original topic/partition/offset).

**Why not just the DB constraint?** You could, and it would be correct. Layers 1 and 2 exist for
cost: at a 30% duplicate rate they keep a third of the traffic, plus all contention on hot payments,
out of the database, which is the hardest component to scale.

---

## Failure scenarios and how each is handled

| # | Scenario | What happens | Proved by |
|---|---|---|---|
| 1 | Gateway re-sends an event (timeout on its side) | Same `eventId` → L1 drops it; if Redis forgot, L3's unique key does | e2e 1, k6 |
| 2 | 50 identical requests at the same instant | `SET NX` is atomic: exactly one claims it, 49 are duplicates | e2e 2 |
| 3 | Redis flushed / TTL expired / failover | L1 misses → L3 `ON CONFLICT` returns 0 rows → DUPLICATE, nothing changes | e2e 3, IT, 238k replay |
| 4 | Redis completely down | L1 fails open, L2 runs unlocked; DB row lock + unique key keep it correct | IT (L3-only concurrency) |
| 5 | Processor **killed** after the Redis claim, before the DB commit | Transaction never committed, offset not committed → redelivery finds `PROCESSING` (not `DONE`) → goes to the lock and L3 → **applied**. (With a single-state key this event would be lost; see above.) | IT `workerCrashAfterRedisClaimBeforeDbCommitDoesNotLoseTheEvent` |
| 6 | Processing throws (e.g. lock timeout) | Our claim is **deleted**, offset not committed, Kafka error handler retries 1s, 2s, 4s | IT, e2e 5b |
| 7 | Processor killed after the DB commit, before `DONE` / the offset commit | Redelivered → `PROCESSING` → L3 finds `processed_events` → DUPLICATE, then marks `DONE` | design + IT (same path as 3) |
| 8 | Kafka down while a webhook arrives | Ingestion waits up to 5 s for the ack, then returns **503 + Retry-After**; the gateway keeps ownership and retries. Never 200 for an event that is not durable. | ingestion test, live check |
| 9 | Ingestion's ack times out but the write actually landed | Gateway retry creates a duplicate record → handled like 1 ("maybe duplicate" beats "maybe lost") | design |
| 10 | Refund arrives before the payment succeeded | State machine says PREMATURE → **parked**, offset committed; applied right after the payment event, still under the lock | e2e 4a/4b |
| 11 | The predecessor never arrives | Sweeper retries with backoff; after 10 attempts (~25 min) → `dead_letter_events` | IT |
| 12 | Contradictory event (`PAYMENT_FAILED` on a PAID order) | INVALID → **no retries** → DLT → DLQ table; replay returns 422 and changes nothing | e2e, IT |
| 13 | Poison message (unparseable JSON from another producer) | Not retryable → DLT immediately; replay refused (409), operator discards | e2e 5a |
| 14 | Transient failure that never clears (stuck worker holds the lock) | Exactly N = 3 retries with backoff → DLT; after the cause is fixed, `POST /admin/dlq/{id}/replay` applies it **once** | e2e 5b |
| 15 | Postgres down | Processing fails → retries → DLT. The DLT consumer itself retries **forever** (its own error handler), so a DB outage cannot dead-letter the dead letters in a loop. | design |
| 16 | Lock lease expires mid-processing (long GC pause) | A second worker may enter; `SELECT FOR UPDATE` serialises them and the unique key + `@Version` reject the loser | design + L3 IT |
| 17 | Consumer rebalance leaves a "zombie" still processing | Same as 16: the lock, then the DB, serialise the overlap | design |
| 18 | Same dead letter replayed twice / concurrently | Second replay → 409; even if it ran, L3 would make it a no-op | e2e 5b |
| 19 | Crash between the order update and publishing `order-events` | Cannot lose it: the outbox row commits with the update; the relay resends anything unpublished | IT |
| 20 | Outbox relay publishes, then crashes before marking | Resent on restart (at-least-once); consumers dedup on `eventId` and drop stale `orderVersion` | design |
| 21 | Several processor instances | Kafka spreads partitions; locks serialise per payment; outbox uses `FOR UPDATE SKIP LOCKED` | design |
| 22 | Forged webhook / tampered amount / replayed capture | HMAC over raw bytes + timestamp in the signed string, ±5 min window, constant-time compare → 401, nothing reaches Kafka | e2e 6 |

---

## Order state machine

```mermaid
stateDiagram-v2
    [*] --> CREATED: first event for a payment
    CREATED --> PAID: PAYMENT_SUCCESS
    CREATED --> FAILED: PAYMENT_FAILED
    PAID --> REFUND_PENDING: REFUND_INITIATED
    REFUND_PENDING --> REFUNDED: REFUND_COMPLETED
    FAILED --> [*]
    REFUNDED --> [*]
```

Every (state, event) pair has one of four outcomes (all 20 combinations are unit-tested):

| Decision | Example | Action |
|---|---|---|
| APPLY | `PAYMENT_SUCCESS` on CREATED | Change state, record event, write outbox |
| PREMATURE | `REFUND_INITIATED` on CREATED | Park, retry after the next transition |
| ALREADY_APPLIED | `PAYMENT_SUCCESS` on REFUNDED | No-op (duplicate, or a stale different event) |
| INVALID | `PAYMENT_FAILED` on PAID | Fail without retries → DLT for a human |

The `CHECK` constraint on `orders.status` enforces the same set of states in the database.

---

## How to run

**Requirements:** Docker (with Compose). Java 21 and Maven 3.9 only to build or test outside Docker.

```bash
docker compose up -d --build      # everything: Kafka, Postgres, Redis, Prometheus, Grafana, 3 services
docker compose ps                 # wait until the services report (healthy)
```

| URL | |
|---|---|
| http://localhost:3000 | Grafana: dashboard **Webhooks / Webhook Idempotency** (admin / admin) |
| http://localhost:9090 | Prometheus |
| http://localhost:8080 | Ingestion API |
| http://localhost:8081 | Processor (`/orders/stats`, `/admin/dlq`) |
| http://localhost:8082 | Mock gateway |

**Drive traffic through the mock gateway:**

```bash
# 2,000 payments with faults; poll the Location it returns
curl -s -X POST localhost:8082/simulations -H 'Content-Type: application/json' -d '{
  "payments": 2000, "duplicatePercent": 30, "outOfOrderPercent": 20,
  "concurrentDuplicatePercent": 10, "concurrentCopies": 5, "seed": 7 }'
curl -s localhost:8082/simulations/<id>            # includes expectedFinalStates
curl -s localhost:8081/orders/stats                # compare with what actually happened

# one event, 50 times at once
curl -s -X POST localhost:8082/deliveries -H 'Content-Type: application/json' \
  -d '{"eventType":"PAYMENT_SUCCESS","eventId":"evt_demo","paymentId":"pay_demo","copies":50,"concurrent":true}'
curl -s localhost:8081/orders/by-payment/pay_demo  # version 1, one processed event

# a forged signature -> 401
curl -s -X POST localhost:8082/deliveries -H 'Content-Type: application/json' \
  -d '{"eventType":"PAYMENT_SUCCESS","invalidSignature":true}'
```

**Sign a webhook yourself:**

```bash
BODY='{"eventId":"evt_1","eventType":"PAYMENT_SUCCESS","paymentId":"pay_1","orderId":"ord_1","amountMinor":49900,"currency":"INR","occurredAt":"2026-10-19T10:00:00Z"}'
T=$(date +%s); SIG=$(printf '%s' "$T.$BODY" | openssl dgst -sha256 -hmac dev-secret-change-me | awk '{print $2}')
curl -i -X POST localhost:8080/webhooks/payments -H 'Content-Type: application/json' \
  -H "X-Webhook-Signature: t=$T,v1=$SIG" -d "$BODY"
```

**Dead-letter queue** (header `X-Admin-Token: dev-admin-token`):

| Endpoint | Result |
|---|---|
| `GET /admin/dlq?status=PENDING&page=0&size=20` | List dead letters |
| `GET /admin/dlq/{id}` | One dead letter, with payload and error |
| `POST /admin/dlq/{id}/replay` | `200 {outcome}` handled · `422` failed again (stays PENDING) · `409` not PENDING or unparseable |
| `POST /admin/dlq/{id}/discard` | `204` |

**Load test:** `./load-test/run.sh` (50k webhooks, 30% duplicates; then verifies the database).
Smaller: `TOTAL=10000 VUS=20 ./load-test/run.sh`.

**Tests:** `mvn verify` (94 tests, about 2 minutes, needs Docker) · `mvn test` (unit tests only).

**From the IDE:** `docker compose up -d postgres redis kafka kafka-init`, then run any service's main
class; its defaults point at `localhost`. Optional Kafka UI: `docker compose --profile tools up -d`
→ http://localhost:8090.

---

## Load test results

`./load-test/run.sh` sends 50,000 HMAC-signed webhooks from k6 (50 virtual users) inside the compose
network. 30% are byte-identical re-sends of an event from the last ~200 requests, so many race their
original on another VU. `load-test/verify.sh` then waits for the processor to drain and checks the
database.

| Run | Throughput | p50 | p95 | **p99** | max | Drain after last request | Orders processed twice | All checks |
|---|---|---|---|---|---|---|---|---|
| 1 | 2,666 req/s | 13.6 ms | 43.3 ms | **76.0 ms** | 256 ms | 34 s | **0** | PASS |
| 2 | 3,129 req/s | 11.8 ms | 36.4 ms | **57.9 ms** | 202 ms | 35 s | **0** | PASS |
| 3 | 2,857 req/s | 12.4 ms | 41.1 ms | **65.3 ms** | 308 ms | 37 s | **0** | PASS |

Checks in every run: 35,008 orders created and 35,008 `processed_events` (= unique events sent),
0 orders with `version > 1`, 35,008 outbox events all published, 0 dead letters, and exactly 14,992
duplicates blocked (= duplicates sent). Reports: [`load-test/results/`](load-test/results/).
All three runs followed a 30k-request warm-up on a fresh stack.

**Read these numbers with care.** They come from a 4-vCPU cloud sandbox where k6, Kafka, Postgres,
Redis, Prometheus, Grafana and three JVMs share the same cores. Latency includes waiting for Kafka's
`acks=all` before answering. Run-to-run variance is noticeable (earlier runs on the same
box ranged from 1,800 to 3,100 req/s). Run `./load-test/run.sh` on your own machine for your own numbers.

**Findings:**
- **The processor is the bottleneck**, at roughly 900–1,000 records/s with 3 consumer threads,
  versus ~2,900 req/s ingestion. Kafka absorbs the burst (lag peaks around 30k records) and the
  processor catches up within ~35 s. That is the point of putting a log between them: the gateway
  gets its fast 200 regardless.
- **Virtual threads vs platform threads in ingestion** (A/B, each warmed up, 20k requests): virtual
  2,732 / 2,751 req/s with p99 64–68 ms; platform 1,989 req/s with p99 122 ms. Two samples per arm
  on a noisy machine: indicative, not conclusive.
- **JIT warm-up dominates the first minute.** After each restart, the first measured run was
  ~40% slower even after a 10k-request warm-up, hence the 30k warm-up for the official runs.
- **Tooling lesson:** `docker compose run k6` once silently *recreated* the ingestion container
  mid-test (a config difference made Compose consider it stale), and clients got DNS failures while
  it was replaced. `run.sh` now uses `--no-deps`, so a load test can never restart the system under
  test.

---

## Observability

![Grafana dashboard](docs/images/grafana-dashboard.png)

*Mixed showcase load: k6 + a fault-injected gateway simulation (reordering → parked events) + a Redis
`FLUSHALL` + 3 poison messages, then 3,000 re-sent webhooks after another flush. Note the DB layer
catching what Redis forgot (right edge of "Duplicates blocked by layer"), the DLQ at 3, and the
consumer lag absorbing the burst.*

The dashboard is provisioned automatically from `infra/grafana/dashboards/webhook-idempotency.json`.

| Metric (Prometheus) | Labels | Meaning |
|---|---|---|
| `events_received_total` | `outcome` = accepted / rejected_signature / rejected_payload / publish_failed | Ingestion results |
| `events_processed_total` | `outcome` = applied / duplicate / parked / stale | Consumer results |
| `duplicates_blocked_total` | `layer` = redis / db | Which layer caught a duplicate |
| `lock_wait_time_seconds` | histogram | Time waiting for the payment lock (L2) |
| `processing_latency_seconds` | histogram | Per-record processing time |
| `retries_total` | | Failed attempts that **will** be retried (not every failure) |
| `events_dead_lettered_total` | `source` = kafka / parked | Gave up |
| `dlq_size` | gauge | PENDING dead letters |
| `outbox_pending`, `outbox_published_total` | | Outbox relay health |
| `redis_degraded_total` | `operation` | Fell back to DB-only guarantees |
| `http_server_requests_seconds` | histogram | Ingestion latency (Spring) |

All tagged counters are registered at 0 on startup: a Prometheus series only exists after its first
increment, and "no data" cannot be told apart from "broken" on a dashboard or in an alert.

---

## Testing

| Level | Where | Count | What it proves |
|---|---|---|---|
| Unit | `*Test` in each module | 56 | HMAC known-answer vectors (checked against `openssl`) and attacks; all 20 state-machine cases; fault planner determinism; HTTP contracts (MockMvc) |
| Integration | `*IT` per module (Testcontainers) | 27 | Each layer in isolation against real Postgres / Redis / Kafka, e.g. "DB layer alone survives 50 concurrent duplicates"; retries, DLT, replay, outbox through a real broker |
| End-to-end | `e2e-tests` | 11 | The **packaged jars** in containers next to Kafka, Postgres and Redis, driven only from outside (signed HTTP, Kafka, SQL, Prometheus) |

**Required scenarios, end-to-end:**

| # | Scenario | Asserted |
|---|---|---|
| 1 | Same event ×10 sequentially | 10× HTTP 200 and 10 consumed, but order `version` = 1, 1 processed row, 1 outbox row |
| 2 | Same event ×50 concurrently (`ExecutorService` + start latch) | Exactly 1 update, 1 outbox row |
| 3 | Redis `FLUSHALL` mid-test | `duplicates_blocked_total{layer="db"}` +1, still 1 update |
| 4 | REFUND before PAID; whole lifecycle reversed | Parked, then REFUND_PENDING / REFUNDED with exactly 2 / 3 updates |
| 5a | Poison message | DLT with **0 retries** (retrying identical bytes cannot help); replay 409, discard 204 |
| 5b | Persistent transient failure | DLT after **exactly N = 3 retries**; replay → APPLIED once; second replay 409 |
| 6 | Invalid HMAC (wrong secret, missing, 10 min old, tampered body) | All 401; nothing on the topic |
| + | 500-payment fault-injected simulation | Final states equal the gateway's expectation; no order updated more than its lifecycle allows |

**Do the tests catch bugs?** A planted bug (re-applying an already-applied event instead of treating
it as a duplicate) passed scenarios 1 and 2, because Redis caught those duplicates, and **failed
scenario 3**. That is exactly why the third layer, and the test that flushes Redis, exist.

---

## Design decisions (interview Q&A)

**Why not Kafka's exactly-once semantics?** Kafka EOS covers read-process-write *within Kafka*. Our
side effect is a Postgres write, and the duplicates are created *upstream*, by the gateway re-sending
the same event as a new HTTP request. Only an idempotent consumer keyed on the gateway's `eventId`
handles that.

**Why claim in Redis before processing, and why two states?** The claim (`SET NX`) is atomic, so
only one of N concurrent copies does the work; the others wait on the lock and then find `DONE`. But
a claim set *before* the work must not mean "done": if the owner dies before committing, a
single-state key would make the redelivery look like a duplicate and lose the event. So the claim is
`PROCESSING` (never trusted as a duplicate) and only `DONE`, written after the commit, short-circuits.

**Why Kafka key = `paymentId`?** Same key → same partition → one consumer, in order, per payment.
That avoids most cross-event races by construction. The lock covers the cases where that guarantee
breaks (rebalances, sweeper, replay, multiple instances).

**Why wait for the Kafka ack before returning 200?** A 200 tells the gateway to stop retrying. Before
the event is durable, that promise could lose a payment. On timeout we answer 503 and the gateway
retries, which might create a duplicate. That is the trade: duplicates are handled, losses are not.

**Why manual offset commits?** The offset is committed only after the transaction committed (or the
record was a known duplicate). With auto-commit, a crash could commit an offset for an event that was
never processed: silent loss.

**Why park early events instead of retrying them?** The event they wait for is on the same partition,
*behind* them. A blocking retry would stall the partition until the early event hit the DLT.

**Why classify exceptions before retrying?** Unparseable JSON or a contradictory transition fails the
same way every time; retrying only stalls the partition. Transient errors (lock timeout, DB blip) get
exponential backoff.

**Why a transactional outbox?** "Update the DB, then publish" is a dual write: a crash in between
loses the event, and publishing first can announce a change that then rolls back. The outbox row
commits with the change; a relay publishes it.

**`INSERT ... ON CONFLICT DO NOTHING` vs catching the unique violation?** Same constraint and same
guarantee. But in Postgres a failed statement aborts the whole transaction, so the duplicate is read
as "0 rows inserted" instead of an exception.

**What if the lock lease expires (GC pause)?** A second worker can get in. Redis locks are not
fencing tokens, so correctness must not depend on them: `SELECT ... FOR UPDATE`, the unique key and
`@Version` reject the loser.

**How does `processed_events` not grow forever?** It must outlive the gateway's retry window (Stripe
retries for up to 3 days). In production: partition it by month and drop partitions older than,
say, 30 days. Redis keys already expire after 24 h.

**How would this scale?** More partitions and processor instances (up to the partition count), Redis
Cluster for L1/L2, a Postgres primary sized for the write path (only unique events reach it), and
the outbox relay replaced by CDC (Debezium) if poll latency matters.

---

## Limitations and next steps

- Single-node Kafka, Redis and Postgres (fine for a demo, not HA). Production: replication factor 3,
  `min.insync.replicas=2`, Redis Sentinel/Cluster, a Postgres replica.
- The processor is the throughput bottleneck (~1k records/s here). Batch-level DB work and more
  partitions/consumers are the levers.
- Blocking retries hold a partition for up to ~7 s; non-blocking retry topics would avoid that, at the
  cost of per-payment ordering during retries.
- Orders are created from the first event for a payment (no separate order API), which keeps the
  demo self-contained.
- The admin API uses a shared token; production needs per-operator identity (OAuth2/mTLS) and an
  audit log.
- The outbox relay polls (up to 500 ms latency); CDC would stream the WAL instead.
- JSON payloads without a schema registry; Avro/Protobuf would enforce the contract on the topic.

---

## Project structure and configuration

```
├── pom.xml                       parent: versions, plugins, modules
├── docker-compose.yml            the whole system (+ profiles: tools, loadtest)
├── Dockerfile                    one multi-stage build, --build-arg MODULE=<service>
├── common/                       event DTO, EventType, WebhookSignature
├── mock-gateway/                 scenario generator, fault planner, sender, /simulations, /deliveries
├── webhook-ingestion/            controller → service → verifier / parser / publisher
├── event-processor/
│   ├── .../idempotency/          L1 RedisDeduplicator, L2 PaymentLockManager
│   ├── .../service/              L3 OrderEventApplier, IdempotentEventProcessor, sweeper
│   ├── .../domain/               OrderStateMachine
│   ├── .../deadletter/ outbox/   DLQ service, outbox relay
│   ├── .../api/                  /orders, /admin/dlq
│   └── resources/db/migration/   V1 schema, V2 nullable DLQ source
├── e2e-tests/                    black-box tests of the packaged services
├── load-test/                    k6 script, run.sh, verify.sh, results/
├── infra/                        kafka topics, prometheus, grafana provisioning + dashboard
└── docs/images/                  dashboard screenshot
```

| Database table | Purpose |
|---|---|
| `orders` | Business state. `CHECK` on status, `@Version` optimistic lock, money as `BIGINT` minor units |
| `processed_events` | **Layer 3**: PK on `event_id`, written in the same transaction as the order change |
| `parked_events` | Valid-but-early events waiting for their predecessor |
| `outbox_events` | Transactional outbox; partial index on unpublished rows |
| `dead_letter_events` | DLT messages for inspection and replay; unique on the original (topic, partition, offset) |

| Environment variable | Default | Service |
|---|---|---|
| `WEBHOOK_SIGNING_SECRET` | `dev-secret-change-me` | gateway, ingestion (must match) |
| `WEBHOOK_TIMESTAMP_TOLERANCE` | `5m` | ingestion |
| `KAFKA_PUBLISH_TIMEOUT` | `5s` | ingestion |
| `IDEMPOTENCY_REDIS_TTL` / `IDEMPOTENCY_PROCESSING_TTL` | `24h` (DONE) / `60s` (claim) | processor |
| `IDEMPOTENCY_LOCK_WAIT` / `IDEMPOTENCY_LOCK_LEASE` | `5s` / `30s` | processor |
| `RETRY_INITIAL_INTERVAL` / `RETRY_MAX_RETRIES` | `1s` / `3` | processor |
| `PARKING_MAX_ATTEMPTS` | `10` | processor |
| `KAFKA_LISTENER_CONCURRENCY` | `3` | processor |
| `ADMIN_TOKEN` | `dev-admin-token` | processor |
| `GATEWAY_DUPLICATE_PERCENT` / `..._OUT_OF_ORDER_PERCENT` / `..._CONCURRENT_DUPLICATE_PERCENT` | `30` / `10` / `5` | gateway |
