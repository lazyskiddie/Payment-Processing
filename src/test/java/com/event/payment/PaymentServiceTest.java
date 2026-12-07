package com.event.payment;

import com.event.payment.Repository.PaymentRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    PaymentRepository repository;
    @Mock PaymentWriter writer;

    PaymentService service;

    static final PaymentRequest REQ = new PaymentRequest("ACC-1", "ACC-2", new BigDecimal("250.50"));

    @BeforeEach
    void setUp() {
        service = new PaymentService(repository, writer, new PaymentMetrics(new SimpleMeterRegistry()));
    }

    private Payment stored(long id, PaymentRequest r) {
        return Payment.builder().id(id).idempotencyKey("key-1").requestHash(PaymentService.fingerprint(r))
                .sourceAccount(r.sourceAccount()).destinationAccount(r.destinationAccount())
                .amount(r.amount()).status(PaymentStatus.PENDING).build();
    }

    @Test
    void newPaymentIsSavedPendingTogetherWithItsOutboxEvent() {
        Payment saved = stored(7L, REQ);
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(writer.savePendingWithOutbox("key-1", PaymentService.fingerprint(REQ), REQ)).thenReturn(saved);

        Payment result = service.processPaymentRequest("key-1", REQ);

        assertThat(result.getId()).isEqualTo(7L);
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.PENDING);
        verify(writer).savePendingWithOutbox("key-1", PaymentService.fingerprint(REQ), REQ);
    }

    @Test
    void sameKeySameBodyReplaysWithoutSaving() {
        Payment existing = stored(1L, REQ);
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.of(existing));

        assertThat(service.processPaymentRequest("key-1", REQ)).isSameAs(existing);

        verify(writer, never()).savePendingWithOutbox(any(), any(), any());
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
        when(writer.savePendingWithOutbox(eq("key-1"), any(), any()))
                .thenThrow(new DataIntegrityViolationException("dup"));

        assertThat(service.processPaymentRequest("key-1", REQ)).isSameAs(winner);
    }

    @Test
    void anIntegrityViolationThatIsNotAKeyRaceIsNotSwallowed() {
        when(repository.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(writer.savePendingWithOutbox(eq("key-1"), any(), any()))
                .thenThrow(new DataIntegrityViolationException("something else"));

        // no winner exists under that key, so this must surface instead of pretending it was a replay
        assertThatThrownBy(() -> service.processPaymentRequest("key-1", REQ))
                .isInstanceOf(DataIntegrityViolationException.class);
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
}
