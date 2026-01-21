package com.saga;

import com.saga.domain.Order;
import com.saga.repository.OrderRepository;
import com.saga.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@EmbeddedKafka(partitions = 1, brokerProperties = { "listeners=PLAINTEXT://localhost:9092", "port=9092" })
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=localhost:9092",
        "spring.kafka.consumer.bootstrap-servers=localhost:9092"
})
@Slf4j
class OrderSagaIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @BeforeEach
    void setUp() {
        orderRepository.deleteAll();
    }

    @Test
    void testOrderCreation() {
        // Create an order
        Order order = orderService.createOrder("CUST-001", new BigDecimal("100.00"));

        assertNotNull(order);
        assertNotNull(order.getOrderId());
        assertEquals("CUST-001", order.getCustomerId());
        assertEquals(new BigDecimal("100.00"), order.getAmount());
        assertEquals(Order.OrderStatus.PENDING, order.getStatus());

        log.info("Order created successfully: {}", order.getOrderId());
    }

    @Test
    void testOrderRetrieval() {
        // Create an order
        Order createdOrder = orderService.createOrder("CUST-002", new BigDecimal("250.00"));

        // Retrieve the order
        Order retrievedOrder = orderService.getOrder(createdOrder.getOrderId());

        assertNotNull(retrievedOrder);
        assertEquals(createdOrder.getOrderId(), retrievedOrder.getOrderId());
        assertEquals("CUST-002", retrievedOrder.getCustomerId());
        assertEquals(new BigDecimal("250.00"), retrievedOrder.getAmount());

        log.info("Order retrieved successfully: {}", retrievedOrder.getOrderId());
    }

    @Test
    void testOrderStatusUpdate() {
        // Create an order
        Order order = orderService.createOrder("CUST-003", new BigDecimal("150.00"));

        // Update status
        orderService.updateOrderStatus(order.getOrderId(), Order.OrderStatus.PAYMENT_PROCESSING);

        // Verify status update
        Order updatedOrder = orderService.getOrder(order.getOrderId());
        assertEquals(Order.OrderStatus.PAYMENT_PROCESSING, updatedOrder.getStatus());

        log.info("Order status updated successfully: {}", updatedOrder.getStatus());
    }

    @Test
    void testMultipleOrders() {
        // Create multiple orders
        orderService.createOrder("CUST-004", new BigDecimal("100.00"));
        orderService.createOrder("CUST-005", new BigDecimal("200.00"));
        orderService.createOrder("CUST-006", new BigDecimal("300.00"));

        // Verify all orders exist
        assertEquals(3, orderRepository.count());

        log.info("Multiple orders created successfully");
    }
}

