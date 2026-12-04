package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import com.event.payment.Repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

// Safety net for payments that got stuck. With the outbox, a payment can no longer be lost BEFORE it is
// published; what remains is a consumer that died after claiming it, or an event that ended up on the DLT.
// Recovery is done by queueing a fresh outbox event, so everything still flows through one path.
// Safe with several app instances: the reset is a single atomic UPDATE, and a duplicate outbox event is
// harmless because the consumer claims atomically.
@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentReconciler {

    private final PaymentRepository paymentRepository;
    private final OutboxRepository outboxRepository;

    @Value("${payment.reconcile.stale-after-seconds:60}")
    private long staleAfterSeconds;

    // must be comfortably longer than the slowest real bank call
    @Value("${payment.reconcile.processing-timeout-seconds:300}")
    private long processingTimeoutSeconds;

    @Scheduled(fixedDelayString = "${payment.reconcile.interval-ms:30000}")
    @Transactional
    public void reconcile() {
        // a consumer that died after claiming leaves the row in PROCESSING forever; hand it back
        int reset = paymentRepository.resetStaleProcessing(LocalDateTime.now().minusSeconds(processingTimeoutSeconds));
        if (reset > 0) {
            log.warn("Reset {} stuck PROCESSING payments to PENDING", reset);
        }

        // PENDING for too long and no event queued/recently queued for it -> queue another one
        LocalDateTime cutoff = LocalDateTime.now().minusSeconds(staleAfterSeconds);
        var stale = paymentRepository.findStalePending(cutoff, PageRequest.of(0, 100));
        if (stale.isEmpty()) {
            return;
        }
        log.warn("Re-queueing {} stale PENDING payments", stale.size());
        for (Payment p : stale) {
            outboxRepository.save(OutboxEvent.forPayment(p));
        }
    }
}
