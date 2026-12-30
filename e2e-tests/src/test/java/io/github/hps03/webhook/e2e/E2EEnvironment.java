package io.github.hps03.webhook.e2e;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The whole system in containers, wired like docker-compose.yml:
 * <pre>
 *   test JVM ──HTTP──► ingestion ──► kafka ──► processor ──► postgres
 *            ──HTTP──► gateway ──HTTP──► ingestion                 └──► redis
 *            ──SQL / Kafka / Redis / Prometheus──► (assertions)
 * </pre>
 * Started once per JVM (singleton pattern) and shared by all e2e test classes.
 * Timings that only make tests slow (retry backoff, lock wait) are shortened via the same
 * environment variables an operator would use; everything else is the services' real config.
 */
public final class E2EEnvironment {

    public static final String SIGNING_SECRET = "e2e-signing-secret";
    public static final String ADMIN_TOKEN = "e2e-admin-token";
    public static final int MAX_RETRIES = 3;

    private static final Network NETWORK = Network.newNetwork();

    public static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");   // listener for containers; tests use getBootstrapServers()

    public static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withNetwork(NETWORK)
            .withNetworkAliases("postgres")
            .withDatabaseName("webhooks")
            .withUsername("webhooks")
            .withPassword("webhooks");

    public static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine")
            .withNetwork(NETWORK)
            .withNetworkAliases("redis")
            .withExposedPorts(6379);

    public static final GenericContainer<?> PROCESSOR = service("event-processor", 8081)
            .withEnv("DB_URL", "jdbc:postgresql://postgres:5432/webhooks")
            .withEnv("DB_USERNAME", "webhooks")
            .withEnv("DB_PASSWORD", "webhooks")
            .withEnv("REDIS_HOST", "redis")
            .withEnv("REDIS_PORT", "6379")
            .withEnv("ADMIN_TOKEN", ADMIN_TOKEN)
            .withEnv("RETRY_INITIAL_INTERVAL", "200ms")
            .withEnv("RETRY_MAX_RETRIES", String.valueOf(MAX_RETRIES))
            .withEnv("IDEMPOTENCY_LOCK_WAIT", "500ms")
            .withEnv("OUTBOX_POLL_INTERVAL", "200ms");

    public static final GenericContainer<?> INGESTION = service("webhook-ingestion", 8080);

    public static final GenericContainer<?> GATEWAY = service("mock-gateway", 8082)
            .withEnv("GATEWAY_TARGET_URL", "http://ingestion:8080/webhooks/payments");

    static {
        INGESTION.withNetworkAliases("ingestion");
        Startables.deepStart(KAFKA, POSTGRES, REDIS).join();
        createTopics();
        // The processor runs Flyway on startup, so the schema exists once it is healthy.
        Startables.deepStart(PROCESSOR, INGESTION).join();
        GATEWAY.start();
    }

    private E2EEnvironment() {
    }

    public static String ingestionUrl() { return url(INGESTION, 8080); }
    public static String processorUrl() { return url(PROCESSOR, 8081); }
    public static String gatewayUrl() { return url(GATEWAY, 8082); }
    public static String redisAddress() { return "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379); }

    /** Make sure the static initialiser ran (containers started). */
    public static void ensureStarted() {
    }

    private static GenericContainer<?> service(String module, int port) {
        Path jar = Path.of(System.getProperty("e2e.projectRoot", ".."), module, "target", module + "-0.1.0-SNAPSHOT.jar")
                .toAbsolutePath().normalize();
        if (!Files.exists(jar)) {
            throw new IllegalStateException("Missing " + jar + ". Build the services first: mvn package -DskipTests");
        }
        return new GenericContainer<>(DockerImageName.parse(System.getProperty("e2e.baseImage", "eclipse-temurin:21-jre-alpine")))
                .withNetwork(NETWORK)
                .withCopyFileToContainer(MountableFile.forHostPath(jar), "/app/app.jar")
                .withCommand("java", "-XX:MaxRAMPercentage=50", "-jar", "/app/app.jar")
                .withEnv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
                .withEnv("WEBHOOK_SIGNING_SECRET", SIGNING_SECRET)
                .withExposedPorts(port)
                .waitingFor(Wait.forHttp("/actuator/health").forPort(port).forStatusCode(200)
                        .withStartupTimeout(Duration.ofMinutes(3)))
                .withLogConsumer(new Slf4jLogConsumer(LoggerFactory.getLogger("container." + module)).withSeparateOutputStreams());
    }

    private static void createTopics() {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic("payment-events", 6, (short) 1),
                    new NewTopic("payment-events.DLT", 6, (short) 1),
                    new NewTopic("order-events", 6, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException("Could not create topics", e);
        }
    }

    private static String url(GenericContainer<?> c, int port) {
        return "http://" + c.getHost() + ":" + c.getMappedPort(port);
    }
}
