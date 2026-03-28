package ru.alexpvl.orderservice.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import ru.alexpvl.orderservice.dto.InvalidOrderEvent;
import ru.alexpvl.orderservice.dto.NormalizedOrderEvent;
import ru.alexpvl.orderservice.dto.OrderCreated;

import java.time.Instant;
import java.util.Locale;

@Configuration
public class OrderTopology {

    private static final Logger log = LoggerFactory.getLogger(OrderTopology.class);

    @Bean
    public KStream<String, OrderCreated> ordersTopology(
            StreamsBuilder streamsBuilder,
            JacksonJsonSerde<OrderCreated> orderCreatedSerde,
            JacksonJsonSerde<NormalizedOrderEvent> normalizedOrderEventSerde,
            JacksonJsonSerde<InvalidOrderEvent> invalidOrderEventSerde
    ) {
        KStream<String, OrderCreated> ordersStream = streamsBuilder.stream(
                "orders",
                Consumed.with(Serdes.String(), orderCreatedSerde)
        );

        var branches = ordersStream
                .peek((key, value) -> log.info("Incoming order: key={}, value={}", key, value))
                .split(Named.as("order-"))
                .branch((key, value) -> isValidOrder(value), Branched.as("valid"))
                .defaultBranch(Branched.as("invalid"));

        KStream<String, OrderCreated> validOrders = branches.get("order-valid");
        KStream<String, OrderCreated> invalidOrders = branches.get("order-invalid");

        validOrders
                .mapValues(this::normalize)
                .to("orders-normalized", Produced.with(Serdes.String(), normalizedOrderEventSerde));

        invalidOrders
                .map((key, value) -> KeyValue.pair(
                        key,
                        validationError(key, value)
                ))
                .to("dead-letter-events", Produced.with(Serdes.String(), invalidOrderEventSerde));

        return ordersStream;
    }

    private NormalizedOrderEvent normalize(OrderCreated order) {
        if (order == null) {
            return null;
        }

        return new NormalizedOrderEvent(
                trim(order.orderId()),
                trim(order.userId()),
                trim(order.productId()),
                order.quantity(),
                order.price(),
                order.currency() == null ? null : order.currency().trim().toUpperCase(Locale.ROOT),
                order.createdAt(),
                Instant.now()
        );
    }

    private String trim(String value) {
        return value == null ? null : value.trim();
    }

    private boolean isValidOrder(OrderCreated order) {
        return order.orderId() != null && !order.orderId().isBlank() &&
                order.userId() != null && !order.userId().isBlank() &&
                order.productId() != null && !order.productId().isBlank() &&
                order.quantity() != null && order.quantity() > 0 &&
                order.price() != null && order.price().signum() > 0 &&
                order.currency() != null && !order.currency().isBlank() &&
                order.createdAt() != null;
    }

    private InvalidOrderEvent validationError(String key, OrderCreated orderCreated) {
        return new InvalidOrderEvent(
                key,
                orderCreated,
                buildValidationErrorMessage(orderCreated),
                Instant.now()
        );
    }

    private String buildValidationErrorMessage(OrderCreated order) {
        if (order == null) {
            return "Order payload is null";
        }
        if (order.orderId() == null || order.orderId().isBlank()) {
            return "orderId is blank";
        }
        if (order.userId() == null || order.userId().isBlank()) {
            return "userId is blank";
        }
        if (order.productId() == null || order.productId().isBlank()) {
            return "productId is blank";
        }
        if (order.quantity() == null || order.quantity() <= 0) {
            return "quantity must be greater than 0";
        }
        if (order.price() == null || order.price().signum() <= 0) {
            return "price must be greater than 0";
        }
        if (order.currency() == null || order.currency().isBlank()) {
            return "currency is blank";
        }
        if (order.createdAt() == null) {
            return "createdAt is null";
        }
        return "Unknown validation error";
    }
}
