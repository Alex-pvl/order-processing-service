package ru.alexpvl.orderservice.dto;

import java.math.BigDecimal;
import java.time.Instant;

public record ProductUpdated(
        String productId,
        String name,
        String category,
        BigDecimal price,
        Instant updatedAt
) {
}
