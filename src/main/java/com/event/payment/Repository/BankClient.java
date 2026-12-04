package com.event.payment.Repository;

import com.event.payment.BankResult;

import java.math.BigDecimal;

// Port to the (external) bank. A real implementation MUST send the idempotency key downstream so the bank
// itself de-duplicates: our claim stops duplicate EVENTS, but a crash between "bank charged" and
// "row marked COMPLETED" would still re-send the charge without it.
public interface BankClient {
     // @return the bank's decision (approved or declined)
     // @throws BankUnavailableException transient problem (timeout, 5xx): the caller may retry later
    BankResult charge(String idempotencyKey, BigDecimal amount);
}
