package ru.alexpvl.orderservice.dto;

import java.time.Instant;

public record ShipmentCreated(
        String shipmentId,
        String orderId,
        String status,
        Instant createdAt
) {
}
