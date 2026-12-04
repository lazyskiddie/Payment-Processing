package com.event.payment;

import com.event.payment.Repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.util.HexFormat;
import java.util.regex.Pattern;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    static final String TOPIC = "payment-events";
    private static final Pattern KEY_PATTERN = Pattern.compile("^[A-Za-z0-9._:-]{1,64}$");

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;

    @Value("${payment.reconcile.stale-after-seconds:60}")
    private long staleAfterSeconds;

    // must be comfortably longer than the slowest real bank call
    @Value("${payment.reconcile.processing-timeout-seconds:300}")
    private long processingTimeoutSeconds;

    public Payment processPaymentRequest(String idempotencyKey, PaymentRequest request) {
        validate(idempotencyKey, request);
        String hash = fingerprint(request);

        var existing = paymentRepository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), hash);
        }

        Payment saved;
        try {
            saved = paymentRepository.saveAndFlush(Payment.builder()
                    .idempotencyKey(idempotencyKey)
                    .requestHash(hash)
                    .sourceAccount(request.sourceAccount().trim())
                    .destinationAccount(request.destinationAccount().trim())
                    .amount(request.amount())
                    .status(PaymentStatus.PENDING)
                    .build());
        } catch (DataIntegrityViolationException race) {
            Payment winner = paymentRepository.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> race);
            return replay(winner, hash);
        }

        log.info("Saved PENDING payment id={}", saved.getId());
        publish(saved);
        return saved;
    }

    public Payment findById(Long id) {
        return paymentRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment " + id + " not found"));
    }

    @Scheduled(fixedDelayString = "${payment.reconcile.interval-ms:30000}")
    public void republishStalePending() {
        // a consumer that died after claiming leaves the row in PROCESSING forever; hand it back
        int reset = paymentRepository.resetStaleProcessing(LocalDateTime.now().minusSeconds(processingTimeoutSeconds));
        if (reset > 0) {
            log.warn("Reset {} stuck PROCESSING payments to PENDING", reset);
        }

        LocalDateTime cutoff = LocalDateTime.now().minusSeconds(staleAfterSeconds);
        var stale = paymentRepository.findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(PaymentStatus.PENDING, cutoff);
        if (stale.isEmpty()) {
            return;
        }
        log.warn("Re-publishing {} stale PENDING payments", stale.size());
        for (Payment p : stale) {
            // If Kafka is down every send blocks for max.block.ms (2s); stop after the first failure
            // instead of stalling the scheduler thread for 100 x 2s. The next run retries.
            if (!publish(p)) {
                log.warn("Kafka unavailable; stopping this reconcile run");
                break;
            }
        }
    }


    // Publishes the event. Never throws: the payment row is already committed, so a publish problem must not
    // turn an accepted request into a 500 (the client would retry or assume nothing was stored). The
    // reconciler re-publishes PENDING rows later.
    // @return false if the send failed immediately (e.g. Kafka unreachable), true otherwise
    private boolean publish(Payment p) {
        PaymentEvent event = new PaymentEvent(p.getId(), p.getIdempotencyKey(),
                p.getSourceAccount(), p.getDestinationAccount(), p.getAmount());
        try {
            var future = kafkaTemplate.send(TOPIC, p.getIdempotencyKey(), event);
            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Kafka publish failed for payment {}; reconciler will retry", p.getId(), ex);
                }
            });
            // A metadata timeout completes the future before send() returns, so this detects "Kafka down".
            return !future.isCompletedExceptionally();
        } catch (RuntimeException e) {
            log.error("Kafka publish threw for payment {}; reconciler will retry", p.getId(), e);
            return false;
        }
    }

    private Payment replay(Payment existing, String hash) {
        if (existing.getRequestHash() != null && !existing.getRequestHash().equals(hash)) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Idempotency-Key was already used with a different request body");
        }
        return existing;
    }

    private void validate(String key, PaymentRequest request) {
        if (key == null || !KEY_PATTERN.matcher(key).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Idempotency-Key must be 1-64 chars of letters, digits, '.', '_', ':' or '-'");
        }
        if (request.sourceAccount().trim().equalsIgnoreCase(request.destinationAccount().trim())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Source and destination accounts must differ");
        }
    }

    static String fingerprint(PaymentRequest r) {
        String canonical = r.sourceAccount().trim() + "|" + r.destinationAccount().trim() + "|"
                + r.amount().stripTrailingZeros().toPlainString();
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
