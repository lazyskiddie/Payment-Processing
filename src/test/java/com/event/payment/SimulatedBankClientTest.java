package com.event.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SimulatedBankClientTest {

    SimulatedBankClient bank;

    @BeforeEach
    void setUp() {
        bank = new SimulatedBankClient();
        ReflectionTestUtils.setField(bank, "latencyMs", 0L);
        ReflectionTestUtils.setField(bank, "transientFailureRate", 0.0);
    }

    @Test
    void approvesAmountsWithinTheLimit() {
        assertThat(bank.charge("k1", new BigDecimal("250.50")).approved()).isTrue();
    }

    @Test
    void declinesAmountsAboveTheLimit() {
        BankResult r = bank.charge("k1", new BigDecimal("1000000.01"));
        assertThat(r.approved()).isFalse();
        assertThat(r.declineReason()).contains("exceeds limit");
    }

    @Test
    void sameKeyReturnsTheStoredDecisionInsteadOfChargingAgain() {
        BankResult first = bank.charge("k1", new BigDecimal("10"));
        // even a different amount cannot change a decision the bank already made for this key
        BankResult second = bank.charge("k1", new BigDecimal("2000000"));

        assertThat(second).isEqualTo(first);
        assertThat(bank.invocationCount("k1")).isEqualTo(2);   // called twice, decided once
    }

    @Test
    void transientFailureThrowsAndIsNotRememberedSoRetryWorks() {
        ReflectionTestUtils.setField(bank, "transientFailureRate", 1.0);
        assertThatThrownBy(() -> bank.charge("k1", new BigDecimal("10")))
                .isInstanceOf(BankUnavailableException.class);

        ReflectionTestUtils.setField(bank, "transientFailureRate", 0.0);
        assertThat(bank.charge("k1", new BigDecimal("10")).approved()).isTrue();
    }
}
