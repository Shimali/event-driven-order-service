package com.orderservice.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shimali.orderservice.dto.CreateOrderRequest;
import com.shimali.orderservice.dto.OrderResponse;
import com.orderservice.entity.Order;
import com.orderservice.entity.OutboxEvent;
import com.shimali.orderservice.event.OrderCreatedEvent;
import com.orderservice.repository.OrderRepository;
import com.orderservice.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private static final String ORDER_TOPIC = "order-events";

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    /**
     * Creates an order and writes an outbox event in the SAME transaction.
     * The OutboxPublisher picks up the event and sends it to Kafka asynchronously.
     * This guarantees no event is lost even if Kafka is temporarily unavailable.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        // 1. Persist the order
        Order order = Order.builder()
                .customerId(request.customerId())
                .productId(request.productId())
                .quantity(request.quantity())
                .totalAmount(request.totalAmount())
                .status(Order.OrderStatus.PENDING)
                .build();

        order = orderRepository.save(order);
        log.info("Order created: id={} customer={}", order.getId(), order.getCustomerId());

        // 2. Write outbox event in same transaction
        try {
            OrderCreatedEvent event = OrderCreatedEvent.from(order);
            String payload = objectMapper.writeValueAsString(event);

            OutboxEvent outboxEvent = OutboxEvent.builder()
                    .aggregateType("Order")
                    .aggregateId(order.getId().toString())
                    .eventType("OrderCreated")
                    .payload(payload)
                    .topic(ORDER_TOPIC)
                    .status(OutboxEvent.EventStatus.PENDING)
                    .build();

            outboxEventRepository.save(outboxEvent);
            log.debug("Outbox event written for orderId={}", order.getId());
        } catch (Exception e) {
            log.error("Failed to write outbox event for orderId={}", order.getId(), e);
            throw new RuntimeException("Failed to create outbox event", e);
        }

        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        return orderRepository.findById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getOrdersByCustomer(String customerId) {
        return orderRepository.findByCustomerId(customerId)
                .stream()
                .map(OrderResponse::from)
                .toList();
    }

    @Transactional
    public OrderResponse updateOrderStatus(UUID orderId, Order.OrderStatus newStatus) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));

        order.setStatus(newStatus);
        order = orderRepository.save(order);
        log.info("Order status updated: id={} status={}", orderId, newStatus);
        return OrderResponse.from(order);
    }
}
