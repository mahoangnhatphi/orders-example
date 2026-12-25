package com.example.orderprocessing;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Component
class OutboxPublisher {

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<Object, Object> kafka;
    private final TransactionTemplate transaction;

    OutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<Object, Object> kafka,
                    PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Scheduled(fixedDelayString = "${orders.outbox.poll-delay-ms:250}")
    void publishPending() {
        for (int published = 0; published < 20; published++) {
            if (!Boolean.TRUE.equals(transaction.execute(status -> publishNext()))) {
                return;
            }
        }
    }

    private boolean publishNext() {
        String token = UUID.randomUUID().toString();
        int claimed = jdbc.update("""
                UPDATE order_outbox
                SET claim_token = ?
                WHERE sent_at IS NULL AND claim_token IS NULL
                ORDER BY created_at, event_id
                LIMIT 1
                """, token);
        if (claimed == 0) {
            return false;
        }

        PendingEvent event = jdbc.queryForObject("""
                SELECT event_id, order_id, payload FROM order_outbox WHERE claim_token = ?
                """, (result, row) -> new PendingEvent(result.getString("event_id"),
                result.getString("order_id"), result.getBytes("payload")), token);
        try {
            kafka.send(OrderCreated.TOPIC, event.orderId(), event.payload()).get(12, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted publishing event " + event.eventId(), failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("Could not publish event " + event.eventId(), failure);
        }

        // The claim and acknowledgment marker commit together. A failure releases the claim on rollback.
        jdbc.update("UPDATE order_outbox SET sent_at = CURRENT_TIMESTAMP(6), claim_token = NULL WHERE claim_token = ?",
                token);
        return true;
    }

    private record PendingEvent(String eventId, String orderId, byte[] payload) {
    }
}
