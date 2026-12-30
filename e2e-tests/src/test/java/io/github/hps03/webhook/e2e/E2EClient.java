package io.github.hps03.webhook.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.common.security.WebhookSignature;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** What an outside observer can do: send signed webhooks, call APIs, read SQL, Kafka and metrics. */
public final class E2EClient {

    public static final ObjectMapper JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private E2EClient() {
    }

    // ------------------------------------------------------------------ events and webhooks

    public static PaymentWebhookEvent event(EventType type, String paymentId) {
        return new PaymentWebhookEvent("evt_" + UUID.randomUUID(), type, paymentId, "ord_" + paymentId,
                49_900L, "INR", Instant.now());
    }

    public static String newPaymentId() {
        return "pay_" + UUID.randomUUID().toString().replace("-", "").substring(0, 24);
    }

    public static byte[] body(PaymentWebhookEvent event) {
        try {
            return JSON.writeValueAsBytes(event);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** POSTs the webhook signed with the shared secret, exactly like a gateway would. */
    public static int sendWebhook(PaymentWebhookEvent event) {
        byte[] body = body(event);
        return postWebhook(body, WebhookSignature.sign(E2EEnvironment.SIGNING_SECRET, Instant.now().getEpochSecond(), body));
    }

    public static int postWebhook(byte[] body, String signatureHeaderOrNull) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(E2EEnvironment.ingestionUrl() + "/webhooks/payments"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (signatureHeaderOrNull != null) {
            request.header(WebhookSignature.HEADER, signatureHeaderOrNull);
        }
        return send(request.build()).statusCode();
    }

    // ------------------------------------------------------------------ HTTP

    public static HttpResponse<String> get(String url, Map<String, String> headers) {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).GET();
        headers.forEach(b::header);
        return send(b.build());
    }

    public static HttpResponse<String> post(String url, String jsonBody, Map<String, String> headers) {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(jsonBody == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(jsonBody));
        headers.forEach(b::header);
        return send(b.build());
    }

    public static JsonNode json(HttpResponse<String> response) {
        try {
            return JSON.readTree(response.body());
        } catch (IOException e) {
            throw new IllegalStateException("Not JSON: " + response.body(), e);
        }
    }

    private static HttpResponse<String> send(HttpRequest request) {
        try {
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // ------------------------------------------------------------------ Prometheus metrics

    /**
     * Sums all series of a metric whose labels contain every given label pair, scraped from
     * the service's /actuator/prometheus endpoint.
     */
    public static double metric(String baseUrl, String name, String... labelPairs) {
        String text = get(baseUrl + "/actuator/prometheus", Map.of()).body();
        Pattern line = Pattern.compile("^" + Pattern.quote(name) + "(\\{[^}]*})?\\s+([0-9.eE+-]+)$", Pattern.MULTILINE);
        Matcher m = line.matcher(text);
        double sum = 0;
        while (m.find()) {
            String labels = m.group(1) == null ? "" : m.group(1);
            boolean matches = true;
            for (int i = 0; i < labelPairs.length; i += 2) {
                if (!labels.contains(labelPairs[i] + "=\"" + labelPairs[i + 1] + "\"")) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                sum += Double.parseDouble(m.group(2));
            }
        }
        return sum;
    }

    public static double processorMetric(String name, String... labelPairs) {
        return metric(E2EEnvironment.processorUrl(), name, labelPairs);
    }

    public static double ingestionMetric(String name, String... labelPairs) {
        return metric(E2EEnvironment.ingestionUrl(), name, labelPairs);
    }

    /** Every record the consumer has finished (applied, duplicate, parked, stale). */
    public static double eventsHandled() {
        return processorMetric("events_processed_total");
    }

    // ------------------------------------------------------------------ SQL

    public static long queryLong(String sql, Object... params) {
        try (Connection c = db(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String queryString(String sql, Object... params) {
        try (Connection c = db(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Connection db() throws SQLException {
        var pg = E2EEnvironment.POSTGRES;
        return DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
    }

    public static String orderStatus(String paymentId) {
        return queryString("SELECT status FROM orders WHERE payment_id = ?", paymentId);
    }

    /** @Version column: number of times the order row was updated. */
    public static long orderUpdates(String paymentId) {
        return queryLong("SELECT version FROM orders WHERE payment_id = ?", paymentId);
    }

    public static long processedEvents(String paymentId) {
        return queryLong("SELECT count(*) FROM processed_events WHERE payment_id = ?", paymentId);
    }

    public static long outboxRows(String paymentId) {
        return queryLong("SELECT count(*) FROM outbox_events o JOIN orders r ON r.id = o.aggregate_id WHERE r.payment_id = ?",
                paymentId);
    }

    // ------------------------------------------------------------------ Kafka

    public static void produceRaw(String topic, String key, String value) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, E2EEnvironment.KAFKA.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>(topic, key, value)).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Reads the whole topic from the beginning (fresh consumer group). */
    public static List<ConsumerRecord<String, String>> readTopic(String topic, Duration maxWait) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, E2EEnvironment.KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + maxWait.toMillis();
            int emptyPolls = 0;
            while (System.currentTimeMillis() < deadline && emptyPolls < 3) {
                var batch = consumer.poll(Duration.ofMillis(500));
                if (batch.isEmpty() && !records.isEmpty()) {
                    emptyPolls++;
                }
                batch.forEach(records::add);
            }
        }
        return records;
    }

    public static String utf8(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
