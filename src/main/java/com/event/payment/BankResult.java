package com.event.payment;

public record BankResult(boolean approved, String declineReason) {

    public static BankResult approve() {
        return new BankResult(true, null);
    }

    public static BankResult decline(String reason) {
        return new BankResult(false, reason);
    }
}