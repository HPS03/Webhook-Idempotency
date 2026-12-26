package io.github.hps03.webhook.processor;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Applies the Flyway migrations to a real PostgreSQL (same major version as docker-compose)
 * and checks that the constraints the idempotency design relies on actually exist.
 *
 * <p>Plain JDBC, no Spring context, so it needs no Kafka or Redis and runs in seconds.
 */
@Testcontainers
class SchemaMigrationIT {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @BeforeAll
    static void migrate() {
        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration")
                .load()
                .migrate();
    }

    @Test
    void createsAllTables() throws SQLException {
        List<String> tables = new ArrayList<>();
        try (Connection c = connect();
             ResultSet rs = c.getMetaData().getTables(null, "public", "%", new String[]{"TABLE"})) {
            while (rs.next()) {
                tables.add(rs.getString("TABLE_NAME"));
            }
        }
        assertThat(tables).contains(
                "orders", "processed_events", "parked_events", "outbox_events", "dead_letter_events");
    }

    @Test
    void processedEventsRejectsDuplicateEventId() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("INSERT INTO processed_events (event_id, payment_id, event_type) VALUES ('evt_dup', 'pay_1', 'PAYMENT_SUCCESS')");

            // This is the Layer-3 guarantee: the second insert of the same eventId must fail
            // with SQLSTATE 23505 (unique_violation) on the named constraint.
            assertThatThrownBy(() -> s.execute(
                    "INSERT INTO processed_events (event_id, payment_id, event_type) VALUES ('evt_dup', 'pay_1', 'PAYMENT_SUCCESS')"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo("23505"))
                    .hasMessageContaining("pk_processed_events");
        }
    }

    @Test
    void ordersRejectsStatusOutsideStateMachine() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            assertThatThrownBy(() -> s.execute(
                    "INSERT INTO orders (id, payment_id, amount_minor, currency, status) VALUES ('ord_x', 'pay_x', 100, 'INR', 'SHIPPED')"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("ck_orders_status");
        }
    }

    @Test
    void deadLetterRejectsSameSourceRecordTwice() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            String insert = "INSERT INTO dead_letter_events (source_topic, source_partition, source_offset, payload) "
                    + "VALUES ('payment-events', 0, 42, 'not-json')";
            s.execute(insert);
            assertThatThrownBy(() -> s.execute(insert))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("uq_dead_letter_source");
        }
    }

    @Test
    void outboxGeneratesIdAndStartsUnpublished() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload) "
                    + "VALUES ('ORDER', 'ord_1', 'ORDER_PAID', '{\"orderId\":\"ord_1\"}')");
            try (ResultSet rs = s.executeQuery("SELECT id, published_at FROM outbox_events WHERE aggregate_id = 'ord_1'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getObject("id")).isNotNull();
                assertThat(rs.getObject("published_at")).isNull();
            }
        }
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
