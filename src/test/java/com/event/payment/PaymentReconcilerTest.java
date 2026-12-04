package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import com.event.payment.Repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentReconcilerTest {

    @Mock
    PaymentRepository payments;
    @Mock
    OutboxRepository outbox;

    PaymentReconciler reconciler;

    @BeforeEach
    void setUp() {
        reconciler = new PaymentReconciler(payments, outbox);
        ReflectionTestUtils.setField(reconciler, "staleAfterSeconds", 60L);
        ReflectionTestUtils.setField(reconciler, "processingTimeoutSeconds", 300L);
    }

    private Payment pending(long id) {
        return Payment.builder().id(id).idempotencyKey("key-" + id).sourceAccount("ACC-1")
                .destinationAccount("ACC-2").amount(new BigDecimal("10.00")).status(PaymentStatus.PENDING).build();
    }

    @Test
    void stalePendingPaymentsGetANewOutboxEvent() {
        when(payments.resetStaleProcessing(any())).thenReturn(2);
        when(payments.findStalePending(any(LocalDateTime.class), any(Pageable.class)))
                .thenReturn(List.of(pending(1), pending(2)));

        reconciler.reconcile();

        ArgumentCaptor<OutboxEvent> saved = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox, times(2)).save(saved.capture());
        assertThat(saved.getAllValues()).extracting(OutboxEvent::getPaymentId).containsExactly(1L, 2L);
        assertThat(saved.getAllValues()).allSatisfy(e -> assertThat(e.getPublishedAt()).isNull());
    }

    @Test
    void doesNothingWhenNothingIsStuck() {
        when(payments.findStalePending(any(LocalDateTime.class), any(Pageable.class))).thenReturn(List.of());

        reconciler.reconcile();

        verify(outbox, never()).save(any());
    }
}
