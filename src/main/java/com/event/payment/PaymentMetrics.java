package com.event.payment;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;


// Business metrics (exposed on /actuator/prometheus, charted in the Grafana dashboard).
// Prometheus names: payments_submitted_total, payments_replayed_total, payments_completed_total, ...
@Component
public class PaymentMetrics {

    private final Counter submitted;
    private final Counter replayed;
    private final Counter completed;
    private final Counter failed;
    private final Counter claimReleased;
    private final Counter deadLettered;
    private final Counter outboxPublished;
    private final Timer bankLatency;

    public PaymentMetrics(MeterRegistry registry) {
        submitted = Counter.builder("payments.submitted").description("New payments accepted").register(registry);
        replayed = Counter.builder("payments.replayed")
                .description("Requests answered from an existing payment (same Idempotency-Key)").register(registry);
        completed = Counter.builder("payments.completed").description("Payments approved by the bank").register(registry);
        failed = Counter.builder("payments.failed").description("Payments declined by the bank").register(registry);
        claimReleased = Counter.builder("payments.claim.released")
                .description("Bank unavailable: claim handed back for retry").register(registry);
        deadLettered = Counter.builder("payments.dead.lettered")
                .description("Messages parked on the dead-letter topic").register(registry);
        outboxPublished = Counter.builder("payments.outbox.published")
                .description("Outbox rows acknowledged by Kafka").register(registry);
        bankLatency = Timer.builder("payments.bank.call").description("Time spent in the bank call")
                .publishPercentileHistogram().register(registry);
    }

    public void submitted() { submitted.increment(); }
    public void replayed() { replayed.increment(); }
    public void completed() { completed.increment(); }
    public void failed() { failed.increment(); }
    public void claimReleased() { claimReleased.increment(); }
    public void deadLettered() { deadLettered.increment(); }
    public void outboxPublished() { outboxPublished.increment(); }

    public <T> T timeBankCall(Supplier<T> call) {
        long start = System.nanoTime();
        try {
            return call.get();
        } finally {
            bankLatency.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }
}
