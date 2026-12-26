package io.github.hps03.webhook.processor.repository;

import io.github.hps03.webhook.processor.entity.Order;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, String> {

    /**
     * Creates the order in CREATED state if it does not exist yet; a no-op otherwise.
     * Atomic in the database, so two concurrent "first events" for a payment cannot both
     * create it (no check-then-insert race).
     */
    @Modifying
    @Query(value = """
            INSERT INTO orders (id, payment_id, amount_minor, currency, status, version, created_at, updated_at)
            VALUES (:id, :paymentId, :amountMinor, :currency, 'CREATED', 0, now(), now())
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("id") String id, @Param("paymentId") String paymentId,
                       @Param("amountMinor") long amountMinor, @Param("currency") String currency);

    /**
     * SELECT ... FOR UPDATE: row lock held until the transaction ends. This is the DB-level
     * serialisation per payment. It still holds if the Redis lock is unavailable or its lease
     * expired, so the Redis lock is an optimisation and this is the guarantee.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select o from Order o where o.paymentId = :paymentId")
    Optional<Order> findByPaymentIdForUpdate(@Param("paymentId") String paymentId);

    Optional<Order> findByPaymentId(String paymentId);

    @Query("select o.status as status, count(o) as count from Order o group by o.status")
    List<StatusCount> countByStatus();

    interface StatusCount {
        io.github.hps03.webhook.processor.domain.OrderStatus getStatus();
        long getCount();
    }
}
