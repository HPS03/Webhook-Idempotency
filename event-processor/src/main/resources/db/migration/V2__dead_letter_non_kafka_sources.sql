-- =====================================================================================
-- V2: allow dead letters that did not come from a Kafka record.
--
-- Parked events that never become applicable (their predecessor never arrives) are moved
-- to dead_letter_events by the sweeper, directly in SQL. They have no Kafka partition/offset.
--
-- The unique key (source_topic, source_partition, source_offset) still dedups Kafka-sourced
-- rows. PostgreSQL treats NULLs as distinct in unique constraints, so non-Kafka rows
-- (NULL partition/offset) never conflict with each other.
--
-- Example of evolving a schema with Flyway: V1 is never edited, the change is a new version.
-- =====================================================================================
ALTER TABLE dead_letter_events ALTER COLUMN source_partition DROP NOT NULL;
ALTER TABLE dead_letter_events ALTER COLUMN source_offset DROP NOT NULL;

-- Find dead letters for one payment quickly (admin lookups).
CREATE INDEX ix_dead_letter_payment_id ON dead_letter_events (payment_id);
