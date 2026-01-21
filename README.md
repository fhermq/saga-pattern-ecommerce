# Saga Pattern Demo with Kafka

A hands-on reference implementation demonstrating the Choreography-based Saga pattern for distributed transactions using Spring Boot, Apache Kafka, and H2 in-memory database.

🎯 **Project Overview**

This project showcases how to build a robust order processing system using the Saga pattern. It serves as an educational reference for developers learning to coordinate distributed transactions across microservices using event-driven architecture.

**Key Technologies:**
- Java 21
- Spring Boot 3.2.1
- Apache Kafka (Docker)
- H2 Database (in-memory)
- Spring Data JPA
- Lombok

**Status:** ✅ Reference Implementation (Educational)

---

🌟 **Features**

**Core Saga Pattern**
- Choreography-based Saga: Services communicate through Kafka events
- Multi-step Workflow: Order → Payment → Inventory → Shipment → Completion
- Event-driven Coordination: Orchestrator manages saga progression
- Failure Handling: Simulated failure rates for realistic testing

**Production-Grade Components**
- Global Exception Handling: Centralized error management with custom exceptions
- Standardized Error Responses: Structured error DTOs
- Input Validation: Jakarta Bean Validation on request bodies
- Audit Trail: Complete saga event tracking for debugging
- Transactional Safety: Proper transaction isolation for event publishing

**Database Design**
- H2 In-Memory Database: Perfect for development and testing
- JPA Entities: Well-structured domain models
- Saga Event Table: Tracks all events for audit trail
- Order Table: Comprehensive order information storage

---

🚀 **Getting Started**

**Prerequisites**
- Java 21+
- Maven 3.8+
- Docker & Docker Compose

**Installation**

1. Clone the repository
```bash
git clone https://github.com/fhermq/saga-pattern-ecommerce.git
cd saga-pattern-ecommerce
```

2. Start Kafka with Docker
```bash
docker-compose up -d
```
This starts Zookeeper, Kafka, and Kafka UI for monitoring.

3. Build the project
```bash
mvn clean install
```

4. Run the application
```bash
mvn spring-boot:run
```
The application will start on `http://localhost:8080`

**Verify Installation**
```bash
# Access H2 Console
http://localhost:8080/h2-console

# Access Kafka UI
http://localhost:8081

# Run tests
mvn test
```

---

📚 **API Documentation**

**Create Order**

Endpoint: `POST /api/v1/orders`

Request:
```json
{
  "customer_id": "CUST-001",
  "amount": 100.00
}
```

Response (201 Created):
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

**Get Order Status**

Endpoint: `GET /api/v1/orders/{orderId}`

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

**Error Response**

```json
{
  "error": "Order not found",
  "status": 404,
  "timestamp": "2026-01-20T19:40:37.805542"
}
```

---

🏗️ **Project Architecture**

```
src/main/java/com/saga/
├── SagaApplication.java                    # Spring Boot entry point
├── controller/
│   └── OrderController.java                # REST API endpoints
├── service/
│   ├── OrderService.java                   # Creates orders, publishes ORDER_CREATED
│   ├── OrderSagaOrchestrator.java          # Coordinates saga flow, listens to all events
│   ├── PaymentService.java                 # Processes payments, publishes PAYMENT_COMPLETED/FAILED
│   ├── InventoryService.java               # Reserves inventory, publishes INVENTORY_RESERVED/FAILED
│   └── ShipmentService.java                # Ships orders, publishes SHIPMENT_COMPLETED/FAILED
├── repository/
│   ├── OrderRepository.java                # JPA repository for Order persistence
│   └── SagaEventRepository.java            # JPA repository for saga event audit trail
├── domain/
│   ├── Order.java                          # JPA entity: order data, status tracking
│   └── SagaEvent.java                      # JPA entity: event audit trail for debugging
├── event/
│   └── OrderEvent.java                     # Event DTO for Kafka message serialization
├── api/
│   ├── dto/
│   │   ├── CreateOrderRequest.java         # Request DTO: customer_id, amount
│   │   └── OrderResponse.java              # Response DTO: order details with status
│   └── exception/
│       ├── OrderException.java             # Base exception for all order-related errors
│       ├── OrderNotFoundException.java     # 404 when order not found
│       ├── InvalidOrderException.java      # 400 for invalid order data
│       ├── SagaException.java              # 500 for saga orchestration failures
│       └── GlobalExceptionHandler.java     # Centralized exception handling for REST
└── config/
    └── KafkaConfig.java                    # Kafka producer/consumer config, topic creation
```

---

🔑 **Key Concepts**

**Saga Pattern**

A saga is a sequence of local transactions that updates different services and triggers the next transaction. Unlike distributed transactions, sagas use choreography (event-driven) or orchestration (centralized coordinator).

**Choreography-based Saga**

Each service listens for events and publishes new events based on business logic:

1. Order Service creates order → publishes `ORDER_CREATED`
2. Orchestrator receives `ORDER_CREATED` → publishes `PAYMENT_REQUESTED`
3. Payment Service receives `PAYMENT_REQUESTED` → publishes `PAYMENT_COMPLETED` or `PAYMENT_FAILED`
4. Orchestrator receives payment response → publishes `INVENTORY_RESERVED` or stops saga
5. Inventory Service receives `INVENTORY_RESERVED` → publishes `INVENTORY_RESERVED` or `INVENTORY_FAILED`
6. Orchestrator receives inventory response → publishes `SHIPMENT_REQUESTED` or stops saga
7. Shipment Service receives `SHIPMENT_REQUESTED` → publishes `SHIPMENT_COMPLETED` or `SHIPMENT_FAILED`
8. Orchestrator receives shipment response → marks order as `COMPLETED` or `CANCELLED`

**State Transitions**

```
PENDING → PAYMENT_PROCESSING → PAYMENT_COMPLETED → INVENTORY_RESERVED → SHIPMENT_REQUESTED → COMPLETED
            ↓                      ↓                    ↓                      ↓
         PAYMENT_FAILED      INVENTORY_FAILED    SHIPMENT_FAILED        CANCELLED
```

**Event Flow**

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

---

💡 **Best Practices Demonstrated**

**1. Error Handling**
- Custom exception hierarchy extending `OrderException`
- Global exception handler for REST endpoints
- Meaningful error messages for clients
- Proper HTTP status codes (201, 400, 404, 500)

**2. Data Validation**
- Input validation using Jakarta Bean Validation
- Business logic validation in service layer
- `@Valid` annotation on request bodies

**3. Transaction Management**
- Separate transactional methods for database updates
- Separate non-transactional methods for event publishing
- Ensures database commits before events are published
- Prevents race conditions and event ordering issues

**4. Event-Driven Architecture**
- Loose coupling between services
- Asynchronous communication via Kafka
- Event sourcing for audit trail
- Idempotent event handlers

**5. Code Organization**
- Clear separation of concerns (layered architecture)
- DTOs for request/response contracts
- Entities for persistence
- Services for business logic
- Repositories for data access

---

🧪 **Testing**

Run the comprehensive test suite:
```bash
mvn test
```

Tests cover:
- ✅ Successful order processing through all stages
- ✅ Payment failure handling
- ✅ Inventory failure handling
- ✅ Shipment failure handling
- ✅ Event publishing and consumption
- ✅ Order status transitions
- ✅ Saga event audit trail recording

---

⚙️ **Configuration**

**Port Configuration**

| Service | Port | URL |
|---------|------|-----|
| Spring Boot App | 8080 | http://localhost:8080 |
| H2 Console | 8080 | http://localhost:8080/h2-console |
| Kafka | 9092 | localhost:9092 |
| Zookeeper | 2181 | localhost:2181 |
| Kafka UI | 8081 | http://localhost:8081 |

**H2 Console Access**

- **JDBC URL:** `jdbc:h2:mem:sagadb`
- **Driver Class:** `org.h2.Driver`
- **Username:** `sa`
- **Password:** (leave empty)

**Useful SQL Queries**

```sql
-- View all orders
SELECT * FROM orders;

-- View order status progression
SELECT * FROM orders WHERE order_id = 'your-order-id';

-- View saga events (audit trail)
SELECT * FROM saga_events ORDER BY created_at DESC;

-- Count orders by status
SELECT status, COUNT(*) FROM orders GROUP BY status;

-- View failed orders
SELECT * FROM orders WHERE status LIKE '%FAILED%' OR status = 'CANCELLED';
```

---

📊 **Database Schema**

**Orders Table**
```sql
CREATE TABLE orders (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  order_id VARCHAR(36) UNIQUE NOT NULL,
  customer_id VARCHAR(50) NOT NULL,
  amount DECIMAL(19,2) NOT NULL,
  status VARCHAR(50) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL
);

CREATE INDEX idx_order_id ON orders(order_id);
CREATE INDEX idx_customer_id ON orders(customer_id);
CREATE INDEX idx_status ON orders(status);
```

**Saga Events Table**
```sql
CREATE TABLE saga_events (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  saga_id VARCHAR(36) NOT NULL,
  order_id VARCHAR(36) NOT NULL,
  event_type VARCHAR(50) NOT NULL,
  status VARCHAR(50) NOT NULL,
  payload TEXT,
  created_at TIMESTAMP NOT NULL
);

CREATE INDEX idx_saga_id ON saga_events(saga_id);
CREATE INDEX idx_order_id ON saga_events(order_id);
CREATE INDEX idx_event_type ON saga_events(event_type);
```

---

🧪 **Testing the Saga**

**Create Multiple Orders**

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

**Check Order Status**

```bash
curl -X GET "http://localhost:8080/api/v1/orders/{orderId}"
```

**Monitor in Real-Time**

1. **Application Logs:** Watch console output to see events flowing through the saga
2. **H2 Console:** Query the database to see order status changes and saga events
3. **Kafka UI:** Monitor message flow in each topic at http://localhost:8081

**Expected Outcomes**

Run several orders and observe:
- Most orders complete successfully (high success rates)
- Some orders fail at payment stage (10% failure)
- Some orders fail at inventory stage (15% failure)
- Rare shipment failures (5% failure)
- All events logged in `saga_events` table for audit trail

---

🔒 **Failure Handling**

Each service has simulated failure rates to help you practice handling failures:

- **Payment Service:** 10% failure rate
- **Inventory Service:** 15% failure rate
- **Shipment Service:** 5% failure rate

When a service fails, the saga stops at that stage and the order is marked with the appropriate failure status:
- `PAYMENT_FAILED` - Payment processing failed
- `INVENTORY_FAILED` - Inventory reservation failed
- `CANCELLED` - Shipment failed

Failed orders remain in the database for audit purposes. In a production system, you would implement compensating transactions to rollback previous steps.

---

📖 **Monitoring**

**Kafka Topics**

View topics in Kafka UI at http://localhost:8081:
- `order-events` - Order creation events
- `payment-events` - Payment request/response events
- `inventory-events` - Inventory request/response events
- `shipment-events` - Shipment request/response events

**Application Logs**

Check application logs for event flow:
```bash
tail -f logs/application.log
```

**Database Queries**

Query orders and saga events via H2 Console or SQL commands.

---

🧹 **Cleanup**

Stop Docker containers:
```bash
docker-compose down
```

---

📚 **Next Steps for Learning**

1. **Implement Compensating Transactions:** Add rollback logic when a saga step fails
2. **Add Retry Logic:** Implement exponential backoff for transient failures
3. **Dead Letter Queues:** Route permanently failed messages to a DLQ for manual review
4. **Distributed Tracing:** Add Spring Cloud Sleuth for end-to-end request tracing
5. **Timeout Handling:** Implement timeouts for long-running sagas
6. **Metrics & Monitoring:** Add Micrometer metrics to track saga success/failure rates
7. **Idempotency:** Ensure services can handle duplicate messages safely
8. **Event Sourcing:** Store all events as the source of truth instead of just the current state

---

🔗 **Learning Resources**

**External Resources**
- [Saga Pattern](https://microservices.io/patterns/data/saga.html)
- [Spring Kafka Documentation](https://spring.io/projects/spring-kafka)
- [Apache Kafka](https://kafka.apache.org/)
- [Spring Boot Official Guide](https://spring.io/projects/spring-boot)
- [Distributed Transactions](https://microservices.io/patterns/data/saga.html)

---

🤝 **Contributing**

This is an educational reference project. Feel free to:
- Study the implementation
- Adapt patterns for your projects
- Report issues or suggest improvements
- Create learning resources based on this code

---

📝 **License**

This project is provided as-is for educational purposes. Feel free to use it as a reference for your own projects.
