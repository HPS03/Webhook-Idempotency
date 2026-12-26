-- =====================================================================================
-- V1: initial schema for the event-processor.
--
-- Flyway owns the schema (Hibernate runs with ddl-auto=validate). Every change is a new,
-- versioned, immutable migration file, so all environments get an identical,
-- reviewable schema history. Never edit this file after it has been applied; add V2.
--
-- All timestamps are TIMESTAMPTZ (stored as UTC) to avoid timezone bugs across hosts.
-- =====================================================================================


-- -------------------------------------------------------------------------------------
-- orders: the business state that must change exactly once per event.
-- -------------------------------------------------------------------------------------
CREATE TABLE orders (
    id            VARCHAR(64)  NOT NULL,
    payment_id    VARCHAR(64)  NOT NULL,
    amount_minor  BIGINT       NOT NULL,            -- money in paise/cents, never floating point
    currency      CHAR(3)      NOT NULL,
    status        VARCHAR(20)  NOT NULL,
    -- Optimistic-lock version (JPA @Version). Safety net under the Redisson lock:
    -- if a lock lease ever expires mid-processing (long GC pause) and a second worker
    -- runs, the slower UPDATE sees a stale version and fails instead of overwriting.
    -- A distributed lock alone is not a correctness guarantee; the DB is.
    version       BIGINT       NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),

    CONSTRAINT pk_orders PRIMARY KEY (id),
    -- One order per payment; also the lookup path (events carry paymentId).
    CONSTRAINT uq_orders_payment_id UNIQUE (payment_id),
    CONSTRAINT ck_orders_amount_non_negative CHECK (amount_minor >= 0),
    -- The DB rejects any status outside the state machine, even if app code has a bug.
    CONSTRAINT ck_orders_status CHECK (status IN ('CREATED', 'PAID', 'FAILED', 'REFUND_PENDING', 'REFUNDED'))
);


-- -------------------------------------------------------------------------------------
-- processed_events: LAYER 3, the source of truth for idempotency.
--
-- The processor inserts here AND updates `orders` in ONE transaction. The primary key on
-- event_id is the real exactly-once guarantee:
--   * Redis down or flushed?            -> the duplicate INSERT fails here.
--   * Two workers racing past the lock? -> only one INSERT commits, the other rolls back,
--                                          including its order update.
-- A unique violation (SQLSTATE 23505) on this PK therefore means "already done" -> success.
-- -------------------------------------------------------------------------------------
CREATE TABLE processed_events (
    event_id      VARCHAR(64)  NOT NULL,
    payment_id    VARCHAR(64)  NOT NULL,
    event_type    VARCHAR(32)  NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- Named explicitly so the code can recognise exactly this violation.
    CONSTRAINT pk_processed_events PRIMARY KEY (event_id)
);
-- Audit query: "which events touched this payment, in what order?"
CREATE INDEX ix_processed_events_payment_id ON processed_events (payment_id, processed_at);


-- -------------------------------------------------------------------------------------
-- parked_events: valid events that arrived too early for the state machine.
--
-- Example: REFUND_INITIATED arrives while the order is still CREATED (PAYMENT_SUCCESS is
-- delayed). It is not a bug, just early. We cannot block-retry it on the Kafka partition:
-- the PAYMENT_SUCCESS it waits for may be queued BEHIND it on the same partition, so a
-- blocking retry would stall that partition until the refund went to the DLT.
-- Instead we park it here (and commit the offset). After every successful transition for a
-- payment, the processor re-tries that payment's parked events. A scheduled sweeper retries
-- leftovers and dead-letters any that stay stuck too long.
-- -------------------------------------------------------------------------------------
CREATE TABLE parked_events (
    event_id         VARCHAR(64)  NOT NULL,
    payment_id       VARCHAR(64)  NOT NULL,
    event_type       VARCHAR(32)  NOT NULL,
    payload          JSONB        NOT NULL,
    reason           TEXT         NOT NULL,
    attempts         INT          NOT NULL DEFAULT 0,
    parked_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    next_attempt_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- PK on event_id: parking the same early event twice is itself idempotent.
    CONSTRAINT pk_parked_events PRIMARY KEY (event_id)
);
CREATE INDEX ix_parked_events_payment_id ON parked_events (payment_id, parked_at);
CREATE INDEX ix_parked_events_next_attempt ON parked_events (next_attempt_at);


-- -------------------------------------------------------------------------------------
-- outbox_events: transactional outbox.
--
-- Problem: "update DB, then publish to Kafka" is a dual write. A crash between the two
-- loses the event, and publishing first can announce a change that then rolls back.
-- Fix: write the outgoing event into this table in the SAME transaction as the order
-- update. A scheduled publisher reads unpublished rows, sends them to `order-events`,
-- then sets published_at. Delivery is at-least-once, so downstream consumers dedup on `id`.
-- -------------------------------------------------------------------------------------
CREATE TABLE outbox_events (
    id              UUID         NOT NULL DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(32)  NOT NULL,           -- e.g. 'ORDER'
    aggregate_id    VARCHAR(64)  NOT NULL,           -- order id; used as the Kafka key
    event_type      VARCHAR(64)  NOT NULL,           -- e.g. 'ORDER_PAID'
    payload         JSONB        NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,                     -- NULL = not yet published
    attempts        INT          NOT NULL DEFAULT 0,
    last_error      TEXT,

    CONSTRAINT pk_outbox_events PRIMARY KEY (id)
);
-- Partial index: the publisher only scans the (small) unpublished set, oldest first, so
-- the poll stays fast as the published history grows into millions of rows.
-- Multiple processor instances can poll safely with SELECT ... FOR UPDATE SKIP LOCKED.
CREATE INDEX ix_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;


-- -------------------------------------------------------------------------------------
-- dead_letter_events: messages that exhausted retries and landed on payment-events.DLT.
-- Persisted so operators can inspect them and replay via POST /admin/dlq/{id}/replay.
-- -------------------------------------------------------------------------------------
CREATE TABLE dead_letter_events (
    id                BIGSERIAL     NOT NULL,
    event_id          VARCHAR(64),                   -- nullable: a poison message may not even parse
    payment_id        VARCHAR(64),
    source_topic      VARCHAR(255)  NOT NULL,        -- from the kafka_dlt-original-* headers
    source_partition  INT           NOT NULL,
    source_offset     BIGINT        NOT NULL,
    message_key       VARCHAR(255),
    payload           TEXT,                          -- raw TEXT, not JSONB: poison payloads may be invalid JSON
    error_class       VARCHAR(255),
    error_message     TEXT,
    status            VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
    replay_count      INT           NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    last_replayed_at  TIMESTAMPTZ,

    CONSTRAINT pk_dead_letter_events PRIMARY KEY (id),
    -- The DLT consumer is at-least-once too. (topic, partition, offset) uniquely identifies
    -- the original record, so a redelivered DLT message cannot create a second row.
    CONSTRAINT uq_dead_letter_source UNIQUE (source_topic, source_partition, source_offset),
    CONSTRAINT ck_dead_letter_status CHECK (status IN ('PENDING', 'REPLAYED', 'DISCARDED'))
);
CREATE INDEX ix_dead_letter_status ON dead_letter_events (status, created_at);
