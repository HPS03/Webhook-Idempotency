package io.github.hps03.webhook.processor.exception;

/** The replayed event failed again; it stays PENDING. Mapped to 422. */
public class ReplayFailedException extends RuntimeException {
    private final long deadLetterId;

    public ReplayFailedException(long deadLetterId, Throwable cause) {
        super("Replay of dead letter " + deadLetterId + " failed: " + cause.getMessage(), cause);
        this.deadLetterId = deadLetterId;
    }

    public long deadLetterId() {
        return deadLetterId;
    }
}
