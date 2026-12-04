package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

// Ships outbox rows to Kafka. Delivery guarantee: AT LEAST ONCE.
// A row is marked published only after Kafka has acknowledged it. If the app dies (or Kafka times out)
// between "Kafka got it" and "row marked", the row is sent again on the next run. That is safe because the
// consumer claims each payment atomically (PaymentProcessor), so a duplicate event never causes a second charge.
@Component
@Slf4j
@RequiredArgsConstructor
public class OutboxRelay {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final PaymentMetrics metrics;

    @Value("${payment.outbox.batch-size:100}")
    private int batchSize;

    @Value("${payment.outbox.send-timeout-ms:5000}")
    private long sendTimeoutMs;

    @Value("${payment.outbox.retention-hours:24}")
    private long retentionHours;

    @Scheduled(fixedDelayString = "${payment.outbox.poll-interval-ms:500}")
    @Transactional
    public void relay() {
        publishBatch();
    }

    // @return number of events Kafka acknowledged in this run
    int publishBatch() {
        List<OutboxEvent> batch = outboxRepository.lockNextBatch(batchSize);
        if (batch.isEmpty()) {
            return 0;
        }

        // 1) fire all sends (the producer batches them), 2) then wait for the acks
        Map<OutboxEvent, CompletableFuture<SendResult<String, PaymentEvent>>> inFlight = new LinkedHashMap<>();
        for (OutboxEvent event : batch) {
            CompletableFuture<SendResult<String, PaymentEvent>> future;
            try {
                future = kafkaTemplate.send(PaymentService.TOPIC, event.getIdempotencyKey(), event.toEvent());
            } catch (RuntimeException e) {
                log.warn("Kafka send threw for outbox event {}; will retry next run", event.getId(), e);
                break;
            }
            inFlight.put(event, future);
            if (future.isCompletedExceptionally()) {
                // Metadata timeout completes the future before send() returns => Kafka is down.
                // Stop instead of blocking max.block.ms for every remaining row.
                log.warn("Kafka unavailable; stopping this relay run");
                break;
            }
        }

        // One shared deadline, so a dead broker cannot hold this transaction open for batch x timeout.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sendTimeoutMs);
        LocalDateTime now = LocalDateTime.now();
        int published = 0;
        for (var entry : inFlight.entrySet()) {
            OutboxEvent event = entry.getKey();
            long remainingNanos = Math.max(1L, deadline - System.nanoTime());
            try {
                entry.getValue().get(remainingNanos, TimeUnit.NANOSECONDS);
                event.setPublishedAt(now);   // managed entity: flushed when this transaction commits
                published++;
                metrics.outboxPublished();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (ExecutionException | TimeoutException e) {
                // Row stays unpublished and is retried. If the record was in fact delivered later, the
                // retry creates a duplicate event, which the idempotent consumer ignores.
                event.setAttempts(event.getAttempts() + 1);
                log.warn("Outbox event {} not acknowledged (attempt {}): {}",
                        event.getId(), event.getAttempts(), e.toString());
            }
        }
        if (published > 0) {
            log.debug("Outbox: published {} event(s)", published);
        }
        return published;
    }

    // Published rows are only kept for debugging/audit; purge them so the table stays small.
    @Scheduled(fixedDelayString = "${payment.outbox.cleanup-interval-ms:3600000}")
    public void purgePublished() {
        int deleted = outboxRepository.deletePublishedBefore(LocalDateTime.now().minusHours(retentionHours));
        if (deleted > 0) {
            log.info("Outbox: purged {} published row(s) older than {}h", deleted, retentionHours);
        }
    }
}
