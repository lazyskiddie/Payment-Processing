package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import com.event.payment.Repository.PaymentRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

// Point-in-time gauges, read from the database whenever Prometheus scrapes:
// payments_by_status{status="PENDING|PROCESSING|COMPLETED|FAILED"}
// payments_outbox_pending            (events waiting to reach Kafka; should hover near 0)
@Component
public class PaymentGauges {

    public PaymentGauges(MeterRegistry registry, PaymentRepository payments, OutboxRepository outbox) {
        for (PaymentStatus status : PaymentStatus.values()) {
            Gauge.builder("payments.by.status", payments, repo -> repo.countByStatus(status))
                    .description("Payments currently in each status")
                    .tag("status", status.name())
                    .register(registry);
        }
        Gauge.builder("payments.outbox.pending", outbox, OutboxRepository::countUnpublished)
                .description("Outbox rows not yet acknowledged by Kafka")
                .register(registry);
    }
}
