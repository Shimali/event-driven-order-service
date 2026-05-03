package com.orderservice.service;

import com.orderservice.entity.OutboxEvent;
import com.orderservice.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Polls the outbox table for PENDING events and publishes them to Kafka.
 * On failure, increments retryCount. After MAX_RETRIES, moves to DLQ topic.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final int MAX_RETRIES = 3;
    private static final String DLQ_SUFFIX = ".dlq";

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 5000) // every 5 seconds
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxEventRepository
                .findTop50ByStatusOrderByCreatedAtAsc(OutboxEvent.EventStatus.PENDING);

        if (pending.isEmpty()) return;

        log.debug("Publishing {} pending outbox events", pending.size());

        for (OutboxEvent event : pending) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload())
                        .whenComplete((result, ex) -> {
                            if (ex != null) {
                                handleFailure(event, ex);
                            } else {
                                handleSuccess(event);
                                log.info("Event published: type={} aggregateId={} offset={}",
                                        event.getEventType(),
                                        event.getAggregateId(),
                                        result.getRecordMetadata().offset());
                            }
                        });
            } catch (Exception e) {
                handleFailure(event, e);
            }
        }
    }

    private void handleSuccess(OutboxEvent event) {
        event.setStatus(OutboxEvent.EventStatus.PUBLISHED);
        event.setProcessedAt(Instant.now());
        outboxEventRepository.save(event);
    }

    private void handleFailure(OutboxEvent event, Throwable ex) {
        int retries = event.getRetryCount() + 1;
        event.setRetryCount(retries);

        if (retries >= MAX_RETRIES) {
            log.error("Max retries reached for event id={}. Routing to DLQ.", event.getId(), ex);
            // Send to dead-letter topic
            String dlqTopic = event.getTopic() + DLQ_SUFFIX;
            kafkaTemplate.send(dlqTopic, event.getAggregateId(), event.getPayload());
            event.setStatus(OutboxEvent.EventStatus.FAILED);
            event.setProcessedAt(Instant.now());
        } else {
            log.warn("Failed to publish event id={}, retry {}/{}", event.getId(), retries, MAX_RETRIES, ex);
        }
        outboxEventRepository.save(event);
    }
}
