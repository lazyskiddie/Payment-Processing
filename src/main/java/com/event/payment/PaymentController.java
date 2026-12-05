package com.event.payment;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.time.LocalDateTime;

@RestController
@RequestMapping("/api/v1/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    // Account numbers and amounts are deliberately NOT echoed back: there is no auth yet and ids are sequential.
    public record PaymentResponse(Long paymentId, PaymentStatus status, String failureReason,
                                  LocalDateTime createdAt, LocalDateTime processedAt) {
        static PaymentResponse from(Payment p) {
            return new PaymentResponse(p.getId(), p.getStatus(), p.getFailureReason(),
                    p.getCreatedAt(), p.getProcessedAt());
        }
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> submitPayment(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                                         @Valid @RequestBody PaymentRequest request) {

        Payment payment = paymentService.processPaymentRequest(idempotencyKey, request);
        var location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(payment.getId()).toUri();
        return ResponseEntity.accepted().location(location).body(PaymentResponse.from(payment));
    }

    @GetMapping("/{id}")
    public PaymentResponse getPayment(@PathVariable Long id) {
        return PaymentResponse.from(paymentService.findById(id));
    }
}