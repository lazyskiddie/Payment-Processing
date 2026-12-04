package com.event.payment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

// Standalone setup: no Spring context, so no Postgres/Kafka and no dependency on Boot test-slice packages.
@ExtendWith(MockitoExtension.class)
class PaymentControllerTest {

    @Mock PaymentService service;
    MockMvc mvc;

    static final String JSON = "{\"sourceAccount\":\"ACC-1\",\"destinationAccount\":\"ACC-2\",\"amount\":250.50}";

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new PaymentController(service))
                .setControllerAdvice(new ApiExceptionHandler()).build();
    }

    private Payment payment(long id) {
        return Payment.builder().id(id).idempotencyKey("demo-12345").sourceAccount("ACC-1")
                .destinationAccount("ACC-2").amount(new BigDecimal("250.50")).status(PaymentStatus.PENDING).build();
    }

    @Test
    void validRequestReturns202WithLocationAndNoAccountData() throws Exception {
        when(service.processPaymentRequest(eq("demo-12345"), any(PaymentRequest.class))).thenReturn(payment(5L));

        mvc.perform(post("/api/v1/payments").header("Idempotency-Key", "demo-12345")
                        .contentType(MediaType.APPLICATION_JSON).content(JSON))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "http://localhost/api/v1/payments/5"))
                .andExpect(jsonPath("$.paymentId").value(5))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.sourceAccount").doesNotExist());
    }

    @Test
    void missingIdempotencyKeyIs400() throws Exception {
        mvc.perform(post("/api/v1/payments").contentType(MediaType.APPLICATION_JSON).content(JSON))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void invalidBodyIs400WithFieldErrors() throws Exception {
        mvc.perform(post("/api/v1/payments").header("Idempotency-Key", "demo-12345")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sourceAccount\":\"\",\"destinationAccount\":\"ACC-2\",\"amount\":0}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.sourceAccount").exists())
                .andExpect(jsonPath("$.errors.amount").exists());
        verifyNoInteractions(service);
    }

    @Test
    void unknownPaymentIs404() throws Exception {
        when(service.findById(99L)).thenThrow(new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment 99 not found"));
        mvc.perform(get("/api/v1/payments/99")).andExpect(status().isNotFound());
    }

    @Test
    void unexpectedErrorIs500WithoutLeakingDetails() throws Exception {
        when(service.findById(1L)).thenThrow(new RuntimeException("jdbc:postgresql://secret-host failed"));
        mvc.perform(get("/api/v1/payments/1"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.detail").value("Unexpected error"));
    }
}
