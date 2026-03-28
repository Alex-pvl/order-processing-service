package ru.alexpvl.orderservice.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;
import ru.alexpvl.orderservice.dto.*;

@Configuration
public class KafkaSerdeConfiguration {

    @Bean
    public JacksonJsonSerde<OrderCreated> orderCreatedSerde() {
        return new JacksonJsonSerde<>(OrderCreated.class);
    }

    @Bean
    public JacksonJsonSerde<PaymentReceived> paymentReceivedSerde() {
        return new JacksonJsonSerde<>(PaymentReceived.class);
    }

    @Bean
    public JacksonJsonSerde<ShipmentCreated> shipmentCreatedSerde() {
        return new JacksonJsonSerde<>(ShipmentCreated.class);
    }

    @Bean
    public JacksonJsonSerde<ProductUpdated> productUpdatedSerde() {
        return new JacksonJsonSerde<>(ProductUpdated.class);
    }

    @Bean
    public JacksonJsonSerde<NormalizedOrderEvent> normalizedOrderEventSerde() {
        return new JacksonJsonSerde<>(NormalizedOrderEvent.class);
    }

    @Bean
    public JacksonJsonSerde<InvalidOrderEvent> invalidOrderEventSerde() {
        return new JacksonJsonSerde<>(InvalidOrderEvent.class);
    }
}
