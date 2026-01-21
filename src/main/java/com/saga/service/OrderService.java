package com.saga.service;

import com.saga.api.exception.InvalidOrderException;
import com.saga.api.exception.OrderNotFoundException;
import com.saga.domain.Order;
import com.saga.event.OrderEvent;
import com.saga.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Service for managing orders.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private static final BigDecimal MAX_ORDER_AMOUNT = new BigDecimal("1000000.00");
    private static final BigDecimal MIN_ORDER_AMOUNT = BigDecimal.ZERO;

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    /**
     * Create a new order and publish ORDER_CREATED event.
     *
     * @param customerId the customer ID
     * @param amount the order amount
     * @return the created order
     * @throws InvalidOrderException if order data is invalid
     */
    @Transactional
    public Order createOrder(String customerId, BigDecimal amount) {
        validateOrderInput(customerId, amount);
        
        String orderId = UUID.randomUUID().toString();

        Order order = Order.builder()
                .orderId(orderId)
                .customerId(customerId)
                .amount(amount)
                .status(Order.OrderStatus.PENDING)
                .build();

        Order savedOrder = orderRepository.save(order);
        log.info("Order created: orderId={}, customerId={}, amount={}", orderId, customerId, amount);

        // Publish order created event
        OrderEvent event = OrderEvent.builder()
                .orderId(orderId)
                .customerId(customerId)
                .amount(amount)
                .eventType(OrderEvent.EventType.ORDER_CREATED.name())
                .status("CREATED")
                .build();

        kafkaTemplate.send("order-events", orderId, event);
        log.info("Order created event published: orderId={}", orderId);

        return savedOrder;
    }

    /**
     * Update order status.
     *
     * @param orderId the order ID
     * @param status the new status
     * @throws OrderNotFoundException if order not found
     */
    @Transactional
    public void updateOrderStatus(String orderId, Order.OrderStatus status) {
        Order order = orderRepository.findByOrderId(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));

        order.setStatus(status);
        orderRepository.save(order);
        log.info("Order status updated: orderId={}, status={}", orderId, status);
    }

    /**
     * Get order by ID.
     *
     * @param orderId the order ID
     * @return the order
     * @throws OrderNotFoundException if order not found
     */
    public Order getOrder(String orderId) {
        return orderRepository.findByOrderId(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    /**
     * Validate order input parameters.
     *
     * @param customerId the customer ID
     * @param amount the order amount
     * @throws InvalidOrderException if validation fails
     */
    private void validateOrderInput(String customerId, BigDecimal amount) {
        if (customerId == null || customerId.isBlank()) {
            throw new InvalidOrderException("Customer ID cannot be null or empty");
        }

        if (amount == null) {
            throw new InvalidOrderException("Amount cannot be null");
        }

        if (amount.compareTo(MIN_ORDER_AMOUNT) <= 0) {
            throw new InvalidOrderException("Amount must be greater than zero");
        }

        if (amount.compareTo(MAX_ORDER_AMOUNT) > 0) {
            throw new InvalidOrderException(
                String.format("Amount cannot exceed maximum limit of %s", MAX_ORDER_AMOUNT)
            );
        }
    }
}

