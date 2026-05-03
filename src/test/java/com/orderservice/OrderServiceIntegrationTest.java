package com.orderservice;

import com.shimali.orderservice.dto.CreateOrderRequest;
import com.shimali.orderservice.dto.OrderResponse;
import com.orderservice.repository.OrderRepository;
import com.orderservice.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderServiceIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired TestRestTemplate restTemplate;
    @Autowired OrderRepository orderRepository;
    @Autowired OutboxEventRepository outboxEventRepository;

    @Test
    void createOrder_shouldPersistOrderAndWriteOutboxEvent() {
        var request = new CreateOrderRequest(
                "customer-001", "product-42", 3, new BigDecimal("149.99"));

        ResponseEntity<OrderResponse> response = restTemplate
                .postForEntity("/api/v1/orders", request, OrderResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().customerId()).isEqualTo("customer-001");

        // Verify outbox event was written in same transaction
        await().atMost(10, SECONDS).untilAsserted(() -> {
            var events = outboxEventRepository.findAll();
            assertThat(events).hasSize(1);
            assertThat(events.get(0).getEventType()).isEqualTo("OrderCreated");
        });
    }

    @Test
    void getOrder_shouldReturnOrderById() {
        var request = new CreateOrderRequest(
                "customer-002", "product-99", 1, new BigDecimal("49.99"));

        var created = restTemplate.postForEntity("/api/v1/orders", request, OrderResponse.class);
        var orderId = created.getBody().id();

        ResponseEntity<OrderResponse> fetched = restTemplate
                .getForEntity("/api/v1/orders/" + orderId, OrderResponse.class);

        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody().id()).isEqualTo(orderId);
    }
}
