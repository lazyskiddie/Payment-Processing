package com.event.payment.Repository;

import com.event.payment.Payment;
import com.event.payment.PaymentStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface PaymentRepository extends JpaRepository<Payment, Long> {
    Optional<Payment> findByIdempotencyKey(String idempotencyKey);

    long countByStatus(PaymentStatus status);

    // PENDING for too long AND no outbox event is waiting or was queued within the same window.
    // The NOT EXISTS stops the reconciler from re-queueing a payment every run while its event is still
    // on its way (or while the consumer is simply busy).
    @Query("select p from Payment p where p.status = com.event.payment.PaymentStatus.PENDING "
            + "and p.createdAt < :cutoff "
            + "and not exists (select 1 from OutboxEvent o where o.paymentId = p.id "
            + "and (o.publishedAt is null or o.createdAt > :cutoff)) "
            + "order by p.id asc")
    List<Payment> findStalePending(@Param("cutoff") LocalDateTime cutoff, Pageable pageable);

    // Atomic claim: only ONE caller gets 1 back, everyone else gets 0
    // This is what stops two consumers from both calling the bank for the same payment
    @Modifying
    @Transactional
    @Query("update Payment p set p.status = com.event.payment.PaymentStatus.PROCESSING, p.processingStartedAt = :now "
            + "where p.id = :id and p.status = com.event.payment.PaymentStatus.PENDING")
    int markProcessing(@Param("id") Long id, @Param("now") LocalDateTime now);

    @Modifying
    @Transactional
    @Query("update Payment p set p.status = com.event.payment.PaymentStatus.COMPLETED, p.processedAt = :now "
            + "where p.id = :id and p.status = com.event.payment.PaymentStatus.PROCESSING")
    int markCompleted(@Param("id") Long id, @Param("now") LocalDateTime now);

    @Modifying
    @Transactional
    @Query("update Payment p set p.status = com.event.payment.PaymentStatus.FAILED, p.failureReason = :reason, "
            + "p.processedAt = :now where p.id = :id and p.status = com.event.payment.PaymentStatus.PROCESSING")
    int markFailed(@Param("id") Long id, @Param("reason") String reason, @Param("now") LocalDateTime now);

    // The bank could not be reached, so nothing was decided: give the claim back for a retry
    @Modifying
    @Transactional
    @Query("update Payment p set p.status = com.event.payment.PaymentStatus.PENDING, p.processingStartedAt = null "
            + "where p.id = :id and p.status = com.event.payment.PaymentStatus.PROCESSING")
    int releaseClaim(@Param("id") Long id);

    // Consumer crashed after claiming? Put the payment back to PENDING so it gets retried
    @Modifying
    @Transactional
    @Query("update Payment p set p.status = com.event.payment.PaymentStatus.PENDING, p.processingStartedAt = null "
            + "where p.status = com.event.payment.PaymentStatus.PROCESSING and p.processingStartedAt < :cutoff")
    int resetStaleProcessing(@Param("cutoff") LocalDateTime cutoff);
}
