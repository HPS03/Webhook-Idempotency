package io.github.hps03.webhook.processor.exception;

public class OrderNotFoundException extends RuntimeException {
    public OrderNotFoundException(String paymentId) {
        super("No order for payment " + paymentId);
    }
}
