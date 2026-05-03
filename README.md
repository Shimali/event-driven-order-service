# event-driven-order-service

> Production-grade event-driven microservice · Spring Boot 3 · Apache Kafka · Outbox Pattern · PostgreSQL · Testcontainers

## Architecture

```
REST Client
    │
    ▼
OrderController
    │
    ▼
OrderService ──────────────────────────────────┐
    │  (single DB transaction)                 │
    ├── saves Order to orders table            │
    └── writes OutboxEvent to outbox_events    │
                                               │
OutboxPublisher (scheduled every 5s) ◄─────────┘
    │  reads PENDING outbox events
    ├── publishes to Kafka topic
    ├── on success → marks PUBLISHED
    └── on failure → retries (max 3) → routes to DLQ topic
```

### Why the Outbox Pattern?
Without the outbox pattern, you'd call `orderRepository.save()` then `kafkaTemplate.send()`.
If Kafka is down between those two calls, the order is saved but the event is **lost forever**.

The Outbox Pattern solves this by writing both the business entity and the event to the **same database transaction**. The event is only published to Kafka once the DB commit succeeds.

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Framework | Spring Boot 3.3, Java 21 |
| Messaging | Apache Kafka (3 partitions + DLQ) |
| Database | PostgreSQL 15 |
| Migrations | Liquibase |
| Testing | JUnit 5, Mockito, Testcontainers |
| Docs | OpenAPI / Swagger UI |
| Observability | Spring Actuator, Micrometer |
| Local Dev | Docker Compose |

## Running locally

```bash
# 1. Start infrastructure
docker-compose up -d postgres kafka zookeeper kafka-ui

# 2. Run the service
./mvnw spring-boot:run

# 3. Open Swagger UI
open http://localhost:8080/swagger-ui.html

# 4. Open Kafka UI
open http://localhost:8090
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/v1/orders` | Create a new order |
| `GET` | `/api/v1/orders/{id}` | Get order by ID |
| `GET` | `/api/v1/orders/customer/{customerId}` | Get all orders for a customer |
| `PATCH` | `/api/v1/orders/{id}/status?status=CONFIRMED` | Update order status |

### Sample request
```json
POST /api/v1/orders
{
  "customerId": "customer-001",
  "productId": "product-42",
  "quantity": 3,
  "totalAmount": 149.99
}
```

## Running tests

```bash
# Integration tests with Testcontainers (spins up real Postgres + Kafka)
./mvnw test
```

## Key design decisions

- **Outbox Pattern** — guarantees no event loss without distributed transactions
- **Idempotent Kafka producer** — `enable.idempotence=true` prevents duplicates
- **Dead Letter Queue** — after 3 retries, failed events go to `order-events.dlq`
- **Liquibase** — all schema changes are versioned and reproducible
- **Java 21 Records** — used for DTOs and events (immutable, concise)
- **Virtual threads ready** — Spring Boot 3 + Java 21 = Loom-compatible
