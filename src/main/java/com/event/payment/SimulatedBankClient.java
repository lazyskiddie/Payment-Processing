package com.event.payment;

import com.event.payment.Repository.BankClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

// Stand-in for a real bank. Behaves like a well-built one:
// - it de-duplicates on the idempotency key (same key => same answer, charged once);
// - it can fail transiently (payment.bank.transient-failure-rate) so retries can be demonstrated;
// - amounts above 1,000,000 are declined.
// State is in memory and unbounded: fine for a simulator, not for production.
@Component
public class SimulatedBankClient implements BankClient {

    private static final BigDecimal DECLINE_ABOVE = new BigDecimal("1000000");

    @Value("${payment.bank.latency-ms:50}")
    private long latencyMs;

    @Value("${payment.bank.transient-failure-rate:0.0}")
    private double transientFailureRate;

    private final ConcurrentHashMap<String, BankResult> decisions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> invocations = new ConcurrentHashMap<>();

    @Override
    public BankResult charge(String idempotencyKey, BigDecimal amount) {
        invocations.computeIfAbsent(idempotencyKey, k -> new AtomicInteger()).incrementAndGet();

        BankResult already = decisions.get(idempotencyKey);
        if (already != null) {
            return already;   // bank-side idempotency: a repeated call never charges twice
        }

        try {
            Thread.sleep(latencyMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BankUnavailableException("Interrupted while calling bank", e);
        }

        if (ThreadLocalRandom.current().nextDouble() < transientFailureRate) {
            throw new BankUnavailableException("Simulated bank timeout");
        }

        BankResult result = amount.compareTo(DECLINE_ABOVE) <= 0
                ? BankResult.approve()
                : BankResult.decline("Declined: amount exceeds limit");
        BankResult winner = decisions.putIfAbsent(idempotencyKey, result);
        return winner != null ? winner : result;
    }

    // How many times charge() was CALLED for this key (including de-duplicated calls). For tests/diagnostics
    public int invocationCount(String idempotencyKey) {
        AtomicInteger n = invocations.get(idempotencyKey);
        return n == null ? 0 : n.get();
    }
}
