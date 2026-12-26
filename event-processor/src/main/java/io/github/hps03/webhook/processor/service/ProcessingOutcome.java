package io.github.hps03.webhook.processor.service;

/** What happened to one event. Every outcome except an exception means "safe to commit the offset". */
public enum ProcessingOutcome {
    /** Order state changed. The one and only time this event has an effect. */
    APPLIED,
    /** Already processed; nothing changed (blocked by Layer 1 or Layer 3). */
    DUPLICATE,
    /** A different event already made this transition; recorded as processed, no change. */
    STALE,
    /** Valid but early; stored in parked_events and retried after the next transition. */
    PARKED
}
