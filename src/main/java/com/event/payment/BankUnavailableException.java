package com.event.payment;

// Transient bank failure (timeout, connection error, 5xx). Retryable, unlike a decline
public class BankUnavailableException extends RuntimeException {

    public BankUnavailableException(String message) {
        super(message);
    }

    public BankUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
