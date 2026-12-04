package com.event.payment;

import com.event.payment.Repository.OutboxRepository;
import com.event.payment.Repository.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// End-to-end tests against REAL PostgreSQL and Kafka (Testcontainers). They prove the guarantees the unit
// tests can only assume: exactly-once effect under duplicates, races and a Kafka outage.
// Skipped automatically when Docker is not available.
@SpringBootTest(properties = {
        "payment.bank.latency-ms=0",
        "payment.outbox.poll-interval-ms=200",
        "payment.reconcile.interval-ms=3600000",   // keep the reconciler out of the way: the OUTBOX must do the work
        "spring.kafka.consumer.auto-offset-reset=earliest"
})
@Testcontainers(disabledWithoutDocker = true)
class PaymentFlowIntegrationTest {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:15-alpine");

    // same Kafka image as docker-compose.yml (the new KafkaContainer only accepts apache/kafka images)
    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired PaymentService paymentService;
    @Autowired
    PaymentRepository paymentRepository;
    @Autowired
    OutboxRepository outboxRepository;
    @Autowired SimulatedBankClient bank;
    @Autowired KafkaTemplate<String, PaymentEvent> kafkaTemplate;

    private static String newKey() {
        return "it-" + UUID.randomUUID();
    }

    private Payment submit(String key, String amount) {
        return paymentService.processPaymentRequest(key, new PaymentRequest("ACC-A", "ACC-B", new BigDecimal(amount)));
    }

    private PaymentStatus statusOf(Long id) {
        return paymentRepository.findById(id).orElseThrow().getStatus();
    }

    private void awaitStatus(Long id, PaymentStatus expected, Duration timeout) {
        await().atMost(timeout).untilAsserted(() -> assertThat(statusOf(id)).isEqualTo(expected));
    }

    private long outboxRowsFor(Long paymentId) {
        return outboxRepository.findAll().stream().filter(e -> e.getPaymentId().equals(paymentId)).count();
    }

    @Test
    void happyPath_paymentIsPublishedThroughTheOutboxAndCompleted() {
        Payment p = submit(newKey(), "250.50");

        awaitStatus(p.getId(), PaymentStatus.COMPLETED, Duration.ofSeconds(30));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(outboxRepository.findAll().stream()
                        .filter(e -> e.getPaymentId().equals(p.getId()))
                        .allMatch(e -> e.getPublishedAt() != null)).isTrue());
        assertThat(bank.invocationCount(p.getIdempotencyKey())).isEqualTo(1);
    }

    @Test
    void amountOverTheLimitEndsFailedNotCompleted() {
        Payment p = submit(newKey(), "1000000.01");

        awaitStatus(p.getId(), PaymentStatus.FAILED, Duration.ofSeconds(30));
        assertThat(paymentRepository.findById(p.getId()).orElseThrow().getFailureReason()).contains("exceeds limit");
    }

    @Test
    void duplicateEventsCallTheBankExactlyOnce() {
        Payment p = submit(newKey(), "40.00");
        awaitStatus(p.getId(), PaymentStatus.COMPLETED, Duration.ofSeconds(30));

        // Simulate redelivery / a reconciler re-queue: the very same event arrives five more times
        PaymentEvent duplicate = new PaymentEvent(p.getId(), p.getIdempotencyKey(), "ACC-A", "ACC-B", new BigDecimal("40.00"));
        for (int i = 0; i < 5; i++) {
            kafkaTemplate.send(PaymentService.TOPIC, p.getIdempotencyKey(), duplicate);
        }

        // ...and it must stay that way for a while after they are consumed
        await().during(Duration.ofSeconds(4)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(bank.invocationCount(p.getIdempotencyKey())).isEqualTo(1);
            assertThat(statusOf(p.getId())).isEqualTo(PaymentStatus.COMPLETED);
        });
    }

    @Test
    void sixteenConcurrentRequestsWithTheSameKeyCreateExactlyOnePayment() throws Exception {
        String key = newKey();
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);

        List<Future<Long>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();                       // release all threads at the same instant
                return submit(key, "10.00").getId();
            }));
        }
        start.countDown();

        Set<Long> ids = new HashSet<>();
        for (Future<Long> f : futures) {
            ids.add(f.get(30, TimeUnit.SECONDS));
        }
        pool.shutdown();

        assertThat(ids).hasSize(1);                  // everyone got the SAME payment back
        Long id = ids.iterator().next();
        assertThat(outboxRowsFor(id)).isEqualTo(1);  // and exactly one event was queued

        awaitStatus(id, PaymentStatus.COMPLETED, Duration.ofSeconds(30));
        assertThat(bank.invocationCount(key)).isEqualTo(1);
    }

    @Test
    void kafkaOutage_acceptedPaymentsAreNotLostAndCompleteOnceKafkaIsBack() throws Exception {
        var docker = DockerClientFactory.lazyClient();
        List<Payment> payments = new ArrayList<>();

        docker.pauseContainerCmd(kafka.getContainerId()).exec();   // broker is frozen: nothing can be published
        try {
            for (int i = 0; i < 10; i++) {
                payments.add(submit(newKey(), "5.00"));
            }
            // The API still accepts them: they are safely in PostgreSQL (payment + outbox row)
            assertThat(payments).allSatisfy(p -> assertThat(p.getStatus()).isEqualTo(PaymentStatus.PENDING));
            Thread.sleep(3000);   // give the relay a few failed attempts
            assertThat(outboxRepository.countUnpublished()).isGreaterThanOrEqualTo(10);
        } finally {
            docker.unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        // Kafka is back: the relay delivers, the consumer processes, every payment completes
        await().atMost(Duration.ofSeconds(90)).untilAsserted(() ->
                assertThat(payments).allSatisfy(p ->
                        assertThat(statusOf(p.getId())).isEqualTo(PaymentStatus.COMPLETED)));
        // and still exactly one bank call each, even though the relay may have re-sent some events
        assertThat(payments).allSatisfy(p -> assertThat(bank.invocationCount(p.getIdempotencyKey())).isEqualTo(1));
    }
}
