package com.event.payment;

import com.event.payment.Repository.BankClient;
import com.event.payment.Repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentProcessor {

    private final PaymentRepository paymentRepository;
    private final BankClient bankClient;
    private final PaymentMetrics metrics;

    @KafkaListener(topics = PaymentService.TOPIC)
    public void consumePaymentEvent(PaymentEvent event) {
        log.info("Received PaymentEvent for payment {}", event.paymentId());

        // CLAIM FIRST, call the bank second. The conditional UPDATE returns 1 for exactly one consumer, so a
        // duplicate event (outbox retry, reconciler re-queue, redelivery, two consumers) can never trigger a
        // second bank call.
        int claimed = paymentRepository.markProcessing(event.paymentId(), LocalDateTime.now());
        if (claimed == 0) {
            if (!paymentRepository.existsById(event.paymentId())) {
                // goes to the error handler: retried a few times, then to payment-events.DLT
                throw new IllegalStateException("Payment not found: " + event.paymentId());
            }
            log.info("Payment {} already claimed or finished; skipping", event.paymentId());
            return;
        }

        BankResult result;
        try {
            result = metrics.timeBankCall(() -> bankClient.charge(event.idempotencyKey(), event.amount()));
        } catch (BankUnavailableException e) {
            // Nothing was decided. Hand the claim back right away (PROCESSING -> PENDING) so a retry can
            // take it, instead of leaving it stuck until the reconciler's processing timeout.
            paymentRepository.releaseClaim(event.paymentId());
            metrics.claimReleased();
            log.warn("Bank unavailable for payment {}; claim released", event.paymentId());
            throw e;   // Kafka error handler: retry a few times, then DLT. The reconciler re-queues after that.
        }

        if (result.approved()) {
            paymentRepository.markCompleted(event.paymentId(), LocalDateTime.now());
            metrics.completed();
            log.info("Payment {} COMPLETED", event.paymentId());
        } else {
            paymentRepository.markFailed(event.paymentId(), result.declineReason(), LocalDateTime.now());
            metrics.failed();
            log.warn("Payment {} declined: {}", event.paymentId(), result.declineReason());
        }
    }
}
