package io.github.hps03.webhook.processor.exception;

public class AdminUnauthorizedException extends RuntimeException {
    public AdminUnauthorizedException() {
        super("Missing or invalid X-Admin-Token");
    }
}
