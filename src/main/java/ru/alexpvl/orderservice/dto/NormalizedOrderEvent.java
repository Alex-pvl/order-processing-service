package ru.alexpvl.orderservice.dto;

import java.math.BigDecimal;
import java.time.Instant;

public record NormalizedOrderEvent(
        String orderId,
        String userId,
        String productId,
        Integer quantity,
        BigDecimal price,
        String currency,
        Instant createdAt,
        Instant normalizedAt
) {
}
