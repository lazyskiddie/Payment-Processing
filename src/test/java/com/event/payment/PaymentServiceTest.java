package com.event.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock PaymentRepository repository;
    @Mock KafkaTemplate<String, PaymentEvent> kafka;

    PaymentService service;

    static final PaymentRequest REQ = new PaymentRequest("ACC-1", "ACC-2", new BigDecimal("250.50"));

    @BeforeEach
    void setUp() {
        service = new PaymentService(repository, kafka);
        ReflectionTestUtils.setField(service, "staleAfterSeconds", 60L);
        ReflectionTestUtils.setField(service, "processingTimeoutSeconds", 300L);
    }

    private Payment stored(long id, PaymentRequest r) {
        return Payment.builder().id(id).idempotencyKey("key-1").requestHash(PaymentService.fingerprint(r))
                .sourceAccount(r.sourceAccount()).destinationAccount(r.destinationAccount())
                .amount(r.amount()).status(PaymentStatus.PENDING).build();
    }

    @Test
    void newPaymentIsSavedPendingAndPublished() {
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(repository.saveAndFlush(any(Payment.class))).thenAnswer(i -> {
            Payment p = i.getArgument(0);
            p.setId(7L);
            return p;
        });
        when(kafka.send(eq("payment-events"), eq("key-1"), any(PaymentEvent.class)))
                .thenReturn(new CompletableFuture<>());

        Payment result = service.processPaymentRequest("key-1", REQ);

        assertThat(result.getId()).isEqualTo(7L);
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.PENDING);
        verify(kafka).send(eq("payment-events"), eq("key-1"), any(PaymentEvent.class));
    }

    @Test
    void sameKeySameBodyReplaysWithoutSavingOrPublishing() {
        Payment existing = stored(1L, REQ);
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.of(existing));

        assertThat(service.processPaymentRequest("key-1", REQ)).isSameAs(existing);

        verify(repository, never()).saveAndFlush(any());
        verify(kafka, never()).send(anyString(), anyString(), any());
    }

    @Test
    void amountFormattingDoesNotChangeTheFingerprint() {
        Payment existing = stored(1L, REQ);
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.of(existing));

        var sameAmountOtherScale = new PaymentRequest("ACC-1", "ACC-2", new BigDecimal("250.5000"));
        assertThat(service.processPaymentRequest("key-1", sameAmountOtherScale)).isSameAs(existing);
    }

    @Test
    void sameKeyDifferentBodyIs422() {
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.of(stored(1L, REQ)));
        var other = new PaymentRequest("ACC-1", "ACC-2", new BigDecimal("999.00"));

        assertThatThrownBy(() -> service.processPaymentRequest("key-1", other))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY));
    }

    @Test
    void concurrentDuplicateLosingTheInsertRaceReplaysTheWinner() {
        Payment winner = stored(3L, REQ);
        when(repository.findByIdempotencyKey("key-1"))
                .thenReturn(Optional.empty())       // first lookup: nothing yet
                .thenReturn(Optional.of(winner));   // after the unique-constraint violation
        when(repository.saveAndFlush(any())).thenThrow(new DataIntegrityViolationException("dup"));

        assertThat(service.processPaymentRequest("key-1", REQ)).isSameAs(winner);
        verify(kafka, never()).send(anyString(), anyString(), any());
    }

    @Test
    void invalidKeysAreRejected() {
        for (String bad : new String[]{"", "has space", "a/b", "x".repeat(65)}) {
            assertThatThrownBy(() -> service.processPaymentRequest(bad, REQ))
                    .isInstanceOfSatisfying(ResponseStatusException.class,
                            e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST));
        }
    }

    @Test
    void sameSourceAndDestinationIsRejectedCaseInsensitively() {
        var same = new PaymentRequest(" acc-1 ", "ACC-1", new BigDecimal("10"));
        assertThatThrownBy(() -> service.processPaymentRequest("key-1", same))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST));
    }

    @Test
    void kafkaFailureDoesNotFailAnAlreadySavedPayment() {
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(repository.saveAndFlush(any(Payment.class))).thenAnswer(i -> i.getArgument(0));
        when(kafka.send(anyString(), anyString(), any(PaymentEvent.class)))
                .thenThrow(new IllegalStateException("kafka down"));

        // must NOT throw: the row is committed and the reconciler will publish it later
        Payment result = service.processPaymentRequest("key-1", REQ);
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.PENDING);
    }

    @Test
    void reconcilerRepublishesStalePendingAndResetsStuckProcessing() {
        Payment a = stored(1L, REQ), b = stored(2L, REQ);
        when(repository.resetStaleProcessing(any())).thenReturn(2);
        when(repository.findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(eq(PaymentStatus.PENDING), any()))
                .thenReturn(List.of(a, b));
        when(kafka.send(anyString(), anyString(), any(PaymentEvent.class)))
                .thenReturn(new CompletableFuture<>());

        service.republishStalePending();

        verify(kafka, times(2)).send(anyString(), anyString(), any(PaymentEvent.class));
    }

    @Test
    void reconcilerStopsAfterFirstFailedPublish() {
        when(repository.findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(eq(PaymentStatus.PENDING), any()))
                .thenReturn(List.of(stored(1L, REQ), stored(2L, REQ), stored(3L, REQ)));
        // Kafka unreachable: the producer hands back an already-failed future
        when(kafka.send(anyString(), anyString(), any(PaymentEvent.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("metadata timeout")));

        service.republishStalePending();

        verify(kafka, times(1)).send(anyString(), anyString(), any(PaymentEvent.class));
    }
}
