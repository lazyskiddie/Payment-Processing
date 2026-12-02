package com.event.payment;

public record BankResult(boolean approved, String declineReason) {

    public static BankResult approved() {
        return new BankResult(true, null);
    }

    public static BankResult declined(String reason) {
        return new BankResult(false, reason);
    }
}
