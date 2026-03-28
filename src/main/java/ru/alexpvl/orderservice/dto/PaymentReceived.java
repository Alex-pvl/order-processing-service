package ru.alexpvl.orderservice.dto;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentReceived(
        String paymentId,
        String orderId,
        BigDecimal amount,
        String currency,
        Instant paidAt
) {
}
