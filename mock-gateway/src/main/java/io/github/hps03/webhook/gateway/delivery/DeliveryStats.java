package io.github.hps03.webhook.gateway.delivery;

import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe counters for one simulation run or one manual delivery request. */
public class DeliveryStats {

    // per HTTP attempt
    final AtomicLong httpRequests = new AtomicLong();
    final AtomicLong responses2xx = new AtomicLong();
    final AtomicLong responses4xx = new AtomicLong();
    final AtomicLong responses5xx = new AtomicLong();
    final AtomicLong networkErrors = new AtomicLong();
    final AtomicLong retries = new AtomicLong();
    // per logical delivery (after the gateway's own retries)
    final AtomicLong accepted = new AtomicLong();
    final AtomicLong rejected = new AtomicLong();
    final AtomicLong failed = new AtomicLong();

    public Snapshot snapshot() {
        return new Snapshot(httpRequests.get(), responses2xx.get(), responses4xx.get(), responses5xx.get(),
                networkErrors.get(), retries.get(), accepted.get(), rejected.get(), failed.get());
    }

    public record Snapshot(long httpRequests, long responses2xx, long responses4xx, long responses5xx,
                           long networkErrors, long retries,
                           long deliveriesAccepted, long deliveriesRejected, long deliveriesFailed) {
    }
}
