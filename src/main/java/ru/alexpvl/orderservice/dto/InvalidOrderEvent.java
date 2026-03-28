package ru.alexpvl.orderservice.dto;

import java.time.Instant;

public record InvalidOrderEvent(
        String originalKey,
        OrderCreated originalValue,
        String errorMessage,
        Instant failedAt
) {
}
