# Saga Pattern Demo with Kafka and H2

A hands-on practice project implementing the Saga pattern for distributed transactions using Spring Boot, Apache Kafka, and H2 in-memory database.

## Project Overview

This project demonstrates the **Choreography-based Saga pattern** where services communicate through events published to Kafka topics. The saga orchestrates a multi-step order processing workflow:

1. **Order Creation** → Payment Processing → Inventory Reservation → Shipment → Order Completion

### Architecture

- **Order Service**: Creates orders and publishes events
- **Payment Service**: Processes payments asynchronously
- **Inventory Service**: Reserves inventory
- **Shipment Service**: Handles order shipment
- **Saga Orchestrator**: Coordinates the workflow through event listeners

### Technologies

- Java 21
- Spring Boot 3.2.1
- Apache Kafka (via Docker)
- H2 Database (in-memory)
- Spring Data JPA
- Lombok

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          SAGA PATTERN SYSTEM                            │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │                      ORDER SERVICE                               │  │
│  │  ┌─────────────┐  ┌──────────────┐  ┌──────────────────────┐   │  │
│  │  │ Order Table │  │ Saga Events  │  │ Outbox Publisher    │   │  │
│  │  │ (H2)        │  │ Table (H2)   │  │ (Kafka)              │   │  │
│  │  └─────────────┘  └──────────────┘  └──────────────────────┘   │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                  │                                      │
│                                  │ Events                               │
│                                  ▼                                      │
│                    ┌──────────────────────────┐                        │
│                    │   Event Bus (Kafka)      │                        │
│                    │  - order-events          │                        │
│                    │  - payment-events        │                        │
│                    │  - inventory-events      │                        │
│                    │  - shipment-events       │                        │
│                    └──────────────────────────┘                        │
│                                  │                                      │
│                ┌─────────────────┼─────────────────┐                   │
│                ▼                 ▼                 ▼                   │
│        ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│        │   PAYMENT    │  │  INVENTORY   │  │  SHIPMENT    │          │
│        │   SERVICE    │  │   SERVICE    │  │   SERVICE    │          │
│        │              │  │              │  │              │          │
│        │ - Process    │  │ - Reserve    │  │ - Ship Order │          │
│        │   Payments   │  │   Stock      │  │ - Track      │          │
│        │ - Publish    │  │ - Publish    │  │   Shipment   │          │
│        │   Results    │  │   Results    │  │ - Publish    │          │
│        │              │  │   Results    │  │   Results    │          │
│        └──────────────┘  └──────────────┘  └──────────────┘          │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │              SAGA ORCHESTRATOR                                   │  │
│  │  - Listens to all service responses                             │  │
│  │  - Coordinates workflow progression                            │  │
│  │  - Updates order status based on events                        │  │
│  │  - Routes to next service or completes saga                    │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

### Component Responsibilities

| Component | Role | Technology |
|-----------|------|-----------|
| **Order Service** | Creates orders, initiates saga | Spring Boot, H2 |
| **Payment Service** | Processes payments asynchronously | Spring Kafka Consumer |
| **Inventory Service** | Reserves inventory stock | Spring Kafka Consumer |
| **Shipment Service** | Handles order shipment | Spring Kafka Consumer |
| **Saga Orchestrator** | Coordinates workflow between services | Spring Kafka Listener |
| **Event Bus** | Decouples services via async messaging | Apache Kafka |
| **Database** | Persists orders and saga events | H2 In-Memory |

## Prerequisites

- Java 21+
- Maven 3.8+
- Docker & Docker Compose

## Setup & Running

### 1. Start Kafka with Docker

```bash
docker-compose up -d
```

This starts:
- Zookeeper (port 2181)
- Kafka (port 9092)
- Kafka UI (port 8080) - for monitoring

### 2. Build the Project

```bash
mvn clean install
```

### 3. Run the Application

```bash
mvn spring-boot:run
```

The application starts on `http://localhost:8080`

### 4. Access Kafka UI

Monitor Kafka topics and messages at: `http://localhost:8080`

## API Endpoints

### Create Order

```bash
curl -X POST "http://localhost:8080/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "CUST-001", "amount": 100.00}'
```

Response:
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "customer_id": "CUST-001",
  "amount": 100.00,
  "status": "PENDING",
  "created_at": "2026-01-20T19:40:37.805542",
  "updated_at": "2026-01-20T19:40:37.805551"
}
```

### Get Order Status

```bash
curl -X GET "http://localhost:8080/api/v1/orders/{orderId}"
```

Response:
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "customer_id": "CUST-001",
  "amount": 100.00,
  "status": "COMPLETED",
  "created_at": "2026-01-20T19:40:37.805542",
  "updated_at": "2026-01-20T19:40:45.123456"
}
```

## Database Access

H2 Console is available at: `http://localhost:8080/h2-console`

**Connection Details:**
- **JDBC URL**: `jdbc:h2:mem:sagadb`
- **Driver Class**: `org.h2.Driver`
- **Username**: `sa`
- **Password**: (leave empty)

**Query Examples:**
```sql
-- View all orders
SELECT * FROM orders;

-- View order status progression
SELECT * FROM orders WHERE order_id = 'your-order-id';

-- View saga events
SELECT * FROM saga_events ORDER BY created_at DESC;

-- Count orders by status
SELECT status, COUNT(*) FROM orders GROUP BY status;
```

## Testing the Saga

### Create Multiple Orders

```bash
# Create order 1
curl -X POST "http://localhost:8080/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "CUST-001", "amount": 100.00}'

# Create order 2
curl -X POST "http://localhost:8080/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "CUST-002", "amount": 250.00}'

# Create order 3
curl -X POST "http://localhost:8080/api/v1/orders" \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "CUST-003", "amount": 500.00}'
```

### Check Order Status

```bash
curl -X GET "http://localhost:8080/api/v1/orders/{orderId}"
```

### Monitor in Real-Time

1. **Application Logs**: Watch the console output to see events flowing through the saga
2. **H2 Console**: Query the database to see order status changes and saga events
3. **Kafka Topics**: Monitor message flow in each topic

### Expected Outcomes

Run several orders and observe:
- Most orders complete successfully (high success rates)
- Some orders fail at payment stage (10% failure)
- Some orders fail at inventory stage (15% failure)
- Rare shipment failures (5% failure)
- All events are logged in `saga_events` table for audit trail

## Project Structure

```
src/
├── main/
│   ├── java/com/saga/
│   │   ├── SagaApplication.java
│   │   ├── controller/
│   │   │   └── OrderController.java
│   │   ├── domain/
│   │   │   ├── Order.java
│   │   │   └── SagaEvent.java
│   │   ├── event/
│   │   │   └── OrderEvent.java
│   │   ├── repository/
│   │   │   ├── OrderRepository.java
│   │   │   └── SagaEventRepository.java
│   │   ├── service/
│   │   │   ├── OrderService.java
│   │   │   ├── OrderSagaOrchestrator.java
│   │   │   ├── PaymentService.java
│   │   │   ├── InventoryService.java
│   │   │   └── ShipmentService.java
│   │   └── config/
│   │       └── KafkaConfig.java
│   └── resources/
│       └── application.yml
└── test/
    └── java/com/saga/
        └── OrderSagaIntegrationTest.java
```

## Saga Flow

The saga implements a **choreography-based pattern** where services communicate through Kafka events:

1. **Order Creation** 
   - REST API creates order with status `PENDING`
   - OrderService publishes `ORDER_CREATED` event to `order-events` topic

2. **Payment Processing**
   - OrderSagaOrchestrator receives `ORDER_CREATED` event
   - Updates order status to `PAYMENT_PROCESSING`
   - Publishes `PAYMENT_REQUESTED` event to `payment-events` topic

3. **Payment Service Execution**
   - PaymentService listens on `payment-events` topic
   - Processes payment (90% success rate)
   - Publishes response: `PAYMENT_COMPLETED` or `PAYMENT_FAILED`

4. **Inventory Reservation**
   - Orchestrator receives payment response
   - If successful: updates order to `PAYMENT_COMPLETED`, publishes `INVENTORY_RESERVED` to `inventory-events`
   - If failed: updates order to `PAYMENT_FAILED`, saga stops

5. **Inventory Service Execution**
   - InventoryService listens on `inventory-events` topic
   - Reserves inventory (85% success rate)
   - Publishes response: `INVENTORY_RESERVED` or `INVENTORY_FAILED`

6. **Shipment Processing**
   - Orchestrator receives inventory response
   - If successful: updates order to `INVENTORY_RESERVED`, publishes `SHIPMENT_REQUESTED` to `shipment-events`
   - If failed: updates order to `INVENTORY_FAILED`, saga stops

7. **Shipment Service Execution**
   - ShipmentService listens on `shipment-events` topic
   - Ships order (95% success rate)
   - Publishes response: `SHIPMENT_COMPLETED` or `SHIPMENT_FAILED`

8. **Order Completion**
   - Orchestrator receives shipment response
   - If successful: updates order to `COMPLETED`, saga completes
   - If failed: updates order to `CANCELLED`, saga ends in failure

### Event Flow Diagram

```
Order Creation
     ↓
ORDER_CREATED → Orchestrator → PAYMENT_REQUESTED → Payment Service
                                                          ↓
                                            PAYMENT_COMPLETED/FAILED
                                                          ↓
                                            Orchestrator → INVENTORY_RESERVED → Inventory Service
                                                                                      ↓
                                                            INVENTORY_RESERVED/FAILED
                                                                                      ↓
                                                            Orchestrator → SHIPMENT_REQUESTED → Shipment Service
                                                                                                      ↓
                                                                            SHIPMENT_COMPLETED/FAILED
                                                                                                      ↓
                                                                            Orchestrator → Order COMPLETED/CANCELLED
```

## Failure Handling

Each service has simulated failure rates to help you practice handling failures:
- **Payment Service**: 10% failure rate
- **Inventory Service**: 15% failure rate
- **Shipment Service**: 5% failure rate

When a service fails, the saga stops at that stage and the order is marked with the appropriate failure status:
- `PAYMENT_FAILED` - Payment processing failed
- `INVENTORY_FAILED` - Inventory reservation failed
- `CANCELLED` - Shipment failed

Failed orders remain in the database for audit purposes. In a production system, you would implement compensating transactions to rollback previous steps.

## Monitoring

### Logs

Check application logs for event flow:
```bash
tail -f logs/application.log
```

### Kafka Topics

View topics in Kafka UI:
- `order-events`
- `payment-events`
- `inventory-events`
- `shipment-events`

### Database

Query orders and saga events via H2 Console or:
```sql
SELECT * FROM orders;
SELECT * FROM saga_events;
```

## Cleanup

Stop Docker containers:
```bash
docker-compose down
```

## Next Steps for Learning

1. **Implement Compensating Transactions**: Add rollback logic when a saga step fails
2. **Add Retry Logic**: Implement exponential backoff for transient failures
3. **Dead Letter Queues**: Route permanently failed messages to a DLQ for manual review
4. **Distributed Tracing**: Add Spring Cloud Sleuth for end-to-end request tracing
5. **Timeout Handling**: Implement timeouts for long-running sagas
6. **Metrics & Monitoring**: Add Micrometer metrics to track saga success/failure rates
7. **Idempotency**: Ensure services can handle duplicate messages safely
8. **Event Sourcing**: Store all events as the source of truth instead of just the current state

## References

- [Saga Pattern](https://microservices.io/patterns/data/saga.html)
- [Spring Kafka Documentation](https://spring.io/projects/spring-kafka)
- [Apache Kafka](https://kafka.apache.org/)
