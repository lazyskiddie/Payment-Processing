package com.event.payment;

import com.event.payment.Repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Pattern;

// Request intake: validation + idempotency. It does NOT talk to Kafka any more. It saves the payment and an
// outbox row atomically (PaymentWriter); OutboxRelay publishes. Recovery of stuck payments lives in
// PaymentReconciler.
@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    static final String TOPIC = "payment-events";
    private static final Pattern KEY_PATTERN = Pattern.compile("^[A-Za-z0-9._:-]{1,64}$");

    private final PaymentRepository paymentRepository;
    private final PaymentWriter paymentWriter;
    private final PaymentMetrics metrics;

    public Payment processPaymentRequest(String idempotencyKey, PaymentRequest request) {
        validate(idempotencyKey, request);
        String hash = fingerprint(request);

        var existing = paymentRepository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), hash);
        }

        Payment saved;
        try {
            saved = paymentWriter.savePendingWithOutbox(idempotencyKey, hash, request);
        } catch (DataIntegrityViolationException race) {
            // Lost the race against a concurrent request with the same key: return the winner's payment.
            Payment winner = paymentRepository.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> race);
            return replay(winner, hash);
        }

        metrics.submitted();
        log.info("Saved PENDING payment id={} (outbox event queued)", saved.getId());
        return saved;
    }

    public Payment findById(Long id) {
        return paymentRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment " + id + " not found"));
    }

    private Payment replay(Payment existing, String hash) {
        if (existing.getRequestHash() != null && !existing.getRequestHash().equals(hash)) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Idempotency-Key was already used with a different request body");
        }
        metrics.replayed();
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
