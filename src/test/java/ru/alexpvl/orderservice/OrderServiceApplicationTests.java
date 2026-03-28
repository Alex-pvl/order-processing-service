package ru.alexpvl.orderservice;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:9092",
        "spring.kafka.streams.auto-startup=false"
})
class OrderServiceApplicationTests {

    @Autowired
    private ApplicationContext applicationContext;

    @Test
    void contextLoads() {
        assertNotNull(applicationContext);
    }

    @Test
    void shouldRegisterTopologyAndSerdeBeans() {
        assertTrue(applicationContext.containsBean("ordersTopology"));
        assertTrue(applicationContext.containsBean("orderCreatedSerde"));
        assertTrue(applicationContext.containsBean("paymentReceivedSerde"));
        assertTrue(applicationContext.containsBean("shipmentCreatedSerde"));
        assertTrue(applicationContext.containsBean("productUpdatedSerde"));
        assertTrue(applicationContext.containsBean("normalizedOrderEventSerde"));
    }

    @Test
    void shouldRegisterKafkaInfrastructureBeans() {
        assertTrue(applicationContext.containsBean("defaultKafkaStreamsConfig"));
        assertTrue(applicationContext.containsBean("ordersTopic"));
        assertTrue(applicationContext.containsBean("ordersNormalizedTopic"));
    }
}
