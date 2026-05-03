package com.orderservice.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;
import java.util.UUID;

/**
 * Outbox pattern: events are first written to this table within the same
 * DB transaction as the business entity. A separate scheduler then reads
 * pending rows and publishes them to Kafka — guaranteeing at-least-once
 * delivery without distributed transactions.
 */
@Entity
@Table(name = "outbox_events")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false)
    private String aggregateType;   // e.g. "Order"

    @Column(nullable = false)
    private String aggregateId;     // e.g. order UUID

    @Column(nullable = false)
    private String eventType;       // e.g. "OrderCreated"

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;         // JSON

    @Column(nullable = false)
    private String topic;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private EventStatus status;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    private Instant processedAt;

    private Integer retryCount;

    @PrePersist
    protected void onCreate() {
        createdAt = Instant.now();
        if (status == null) status = EventStatus.PENDING;
        if (retryCount == null) retryCount = 0;
    }

    public enum EventStatus {
        PENDING, PUBLISHED, FAILED
    }
}
