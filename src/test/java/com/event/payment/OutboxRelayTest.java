package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock
    OutboxRepository repository;
    @Mock KafkaTemplate<String, PaymentEvent> kafka;

    OutboxRelay relay;

    @BeforeEach
    void setUp() {
        relay = new OutboxRelay(repository, kafka, new PaymentMetrics(new SimpleMeterRegistry()));
        ReflectionTestUtils.setField(relay, "batchSize", 100);
        ReflectionTestUtils.setField(relay, "sendTimeoutMs", 1000L);
        ReflectionTestUtils.setField(relay, "retentionHours", 24L);
    }

    private OutboxEvent row(long id) {
        return OutboxEvent.builder().id(id).paymentId(id).idempotencyKey("key-" + id)
                .sourceAccount("ACC-1").destinationAccount("ACC-2").amount(new BigDecimal("10.00"))
                .createdAt(LocalDateTime.now()).build();
    }

    @Test
    void nothingToDoWhenTheOutboxIsEmpty() {
        when(repository.lockNextBatch(anyInt())).thenReturn(List.of());

        assertThat(relay.publishBatch()).isZero();

        verify(kafka, never()).send(anyString(), anyString(), any(PaymentEvent.class));
    }

    @Test
    void acknowledgedEventsAreMarkedPublished() {
        OutboxEvent a = row(1), b = row(2);
        when(repository.lockNextBatch(anyInt())).thenReturn(List.of(a, b));
        when(kafka.send(eq("payment-events"), anyString(), any(PaymentEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThat(relay.publishBatch()).isEqualTo(2);

        assertThat(a.getPublishedAt()).isNotNull();
        assertThat(b.getPublishedAt()).isNotNull();
        // the key is the idempotency key, so events for one payment stay ordered within a partition
        verify(kafka).send(eq("payment-events"), eq("key-1"), any(PaymentEvent.class));
        verify(kafka).send(eq("payment-events"), eq("key-2"), any(PaymentEvent.class));
    }

    @Test
    void kafkaDownLeavesTheRowUnpublishedAndStopsAfterTheFirstFailure() {
        OutboxEvent a = row(1), b = row(2), c = row(3);
        when(repository.lockNextBatch(anyInt())).thenReturn(List.of(a, b, c));
        // Kafka unreachable: the producer hands back an already-failed future
        when(kafka.send(anyString(), anyString(), any(PaymentEvent.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("metadata timeout")));

        assertThat(relay.publishBatch()).isZero();

        assertThat(a.getPublishedAt()).isNull();      // still in the outbox: nothing is lost
        assertThat(a.getAttempts()).isEqualTo(1);
        assertThat(b.getAttempts()).isZero();         // never attempted
        verify(kafka, times(1)).send(anyString(), anyString(), any(PaymentEvent.class));
    }

    @Test
    void anUnacknowledgedSendIsRetriedLaterNotMarkedPublished() {
        OutboxEvent a = row(1);
        when(repository.lockNextBatch(anyInt())).thenReturn(List.of(a));
        ReflectionTestUtils.setField(relay, "sendTimeoutMs", 50L);
        when(kafka.send(anyString(), anyString(), any(PaymentEvent.class)))
                .thenReturn(new CompletableFuture<>());   // never completes: broker not answering

        assertThat(relay.publishBatch()).isZero();

        assertThat(a.getPublishedAt()).isNull();
        assertThat(a.getAttempts()).isEqualTo(1);
    }

    @Test
    void purgeDeletesOnlyOldPublishedRows() {
        relay.purgePublished();
        verify(repository).deletePublishedBefore(any(LocalDateTime.class));
    }
}
