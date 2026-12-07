package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import com.event.payment.Repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

// The one place where a payment is created. Payment row + outbox row are written in ONE transaction:
// either both exist or neither does. This is what removes the old "saved but never published" gap.
// Why a separate bean: the unique-key race (two requests, same Idempotency-Key) surfaces as an exception
// when this transaction flushes. PaymentService must catch it OUTSIDE the transaction, because a Postgres
// transaction that hit a constraint violation is aborted and cannot run further queries. Putting
// @Transactional on a method called from inside PaymentService would not work either (self-invocation
// bypasses the Spring proxy), hence a separate bean.
@Service
@RequiredArgsConstructor
public class PaymentWriter {

    private final PaymentRepository paymentRepository;
    private final OutboxRepository outboxRepository;

    @Transactional
    public Payment savePendingWithOutbox(String idempotencyKey, String requestHash, PaymentRequest request) {
        Payment saved = paymentRepository.saveAndFlush(Payment.builder()
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .sourceAccount(request.sourceAccount().trim())
                .destinationAccount(request.destinationAccount().trim())
                .amount(request.amount())
                .status(PaymentStatus.PENDING)
                .build());
        outboxRepository.save(OutboxEvent.forPayment(saved));
        return saved;
    }
}
