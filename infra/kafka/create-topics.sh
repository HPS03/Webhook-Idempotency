#!/bin/bash
# Creates topics explicitly instead of relying on broker auto-creation (disabled in compose).
# Explicit creation means partition counts are a reviewed decision, not an accident.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
KT=/opt/kafka/bin/kafka-topics.sh

create() {
  local topic=$1 partitions=$2
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$topic" --partitions "$partitions" --replication-factor 1
}

# payment-events: key = paymentId -> all events of one payment land on one partition (ordering).
# 6 partitions = up to 6 consumers processing different payments in parallel.
create payment-events 6

# DLT: same partition count, because Spring's DeadLetterPublishingRecoverer by default
# writes a failed record to the SAME partition number on the DLT.
create payment-events.DLT 6

# order-events: published by the transactional outbox, keyed by orderId.
create order-events 6

"$KT" --bootstrap-server "$BOOTSTRAP" --list
