package com.event.payment;

import com.event.payment.Repository.BankClient;
import com.event.payment.Repository.PaymentRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentProcessorTest {

    @Mock
    PaymentRepository repository;
    @Mock
    BankClient bank;
    PaymentProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new PaymentProcessor(repository, bank, new PaymentMetrics(new SimpleMeterRegistry()));
    }

    private PaymentEvent event(String amount) {
        return new PaymentEvent(1L, "key-1", "ACC-1", "ACC-2", new BigDecimal(amount));
    }

    @Test
    void claimedAndApprovedPaymentIsCompleted() {
        when(repository.markProcessing(eq(1L), any(LocalDateTime.class))).thenReturn(1);
        when(bank.charge(eq("key-1"), any(BigDecimal.class))).thenReturn(BankResult.approve());

        processor.consumePaymentEvent(event("250.50"));

        verify(repository).markCompleted(eq(1L), any(LocalDateTime.class));
        verify(repository, never()).markFailed(any(), anyString(), any());
    }

    @Test
    void declinedPaymentIsMarkedFailedWithTheBanksReason() {
        when(repository.markProcessing(eq(1L), any(LocalDateTime.class))).thenReturn(1);
        when(bank.charge(eq("key-1"), any(BigDecimal.class)))
                .thenReturn(BankResult.decline("Declined: amount exceeds limit"));

        processor.consumePaymentEvent(event("1000000.01"));

        verify(repository).markFailed(eq(1L), eq("Declined: amount exceeds limit"), any(LocalDateTime.class));
        verify(repository, never()).markCompleted(any(), any());
    }

    @Test
    void duplicateEventNeverCallsTheBankOrChangesState() {
        when(repository.markProcessing(eq(1L), any(LocalDateTime.class))).thenReturn(0);
        when(repository.existsById(1L)).thenReturn(true);

        processor.consumePaymentEvent(event("10"));

        verifyNoInteractions(bank);
        verify(repository, never()).markCompleted(any(), any());
        verify(repository, never()).markFailed(any(), anyString(), any());
    }

    @Test
    void unknownPaymentThrowsSoTheErrorHandlerCanRetryThenDeadLetter() {
        when(repository.markProcessing(eq(1L), any(LocalDateTime.class))).thenReturn(0);
        when(repository.existsById(1L)).thenReturn(false);

        assertThatThrownBy(() -> processor.consumePaymentEvent(event("10")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void bankOutageReleasesTheClaimAndRethrowsForRetry() {
        when(repository.markProcessing(eq(1L), any(LocalDateTime.class))).thenReturn(1);
        when(bank.charge(eq("key-1"), any(BigDecimal.class))).thenThrow(new BankUnavailableException("timeout"));

        assertThatThrownBy(() -> processor.consumePaymentEvent(event("10")))
                .isInstanceOf(BankUnavailableException.class);

        // nothing was decided, so the payment goes back to PENDING instead of being stuck in PROCESSING
        verify(repository).releaseClaim(1L);
        verify(repository, never()).markCompleted(any(), any());
        verify(repository, never()).markFailed(any(), anyString(), any());
    }
}
