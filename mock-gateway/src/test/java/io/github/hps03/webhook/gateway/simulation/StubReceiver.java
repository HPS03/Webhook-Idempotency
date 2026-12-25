package io.github.hps03.webhook.gateway.simulation;

import com.sun.net.httpserver.HttpServer;
import io.github.hps03.webhook.common.security.WebhookSignature;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.function.IntUnaryOperator;

/**
 * Tiny in-process HTTP server standing in for the ingestion API. Records every request,
 * checks its HMAC, and answers with a scripted status code.
 */
final class StubReceiver implements AutoCloseable {

    record Received(String body, boolean signatureValid, Instant at) {
    }

    private final HttpServer server;
    private final Queue<Received> received = new ConcurrentLinkedQueue<>();
    private volatile IntUnaryOperator statusForRequestNumber = n -> 200;

    StubReceiver(String secret) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/webhooks/payments", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            String signature = exchange.getRequestHeaders().getFirst(WebhookSignature.HEADER);
            boolean valid = WebhookSignature.verify(secret, signature, body, Instant.now(), Duration.ofMinutes(5)).isValid();
            received.add(new Received(new String(body), valid, Instant.now()));
            int status = statusForRequestNumber.applyAsInt(received.size());
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.start();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/webhooks/payments";
    }

    void respondWith(IntUnaryOperator statusForRequestNumber) {
        this.statusForRequestNumber = statusForRequestNumber;
    }

    Queue<Received> received() {
        return received;
    }

    void reset() {
        received.clear();
        statusForRequestNumber = n -> 200;
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
