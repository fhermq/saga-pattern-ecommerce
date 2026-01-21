package com.saga.service;

import com.saga.domain.Order;
import com.saga.domain.SagaEvent;
import com.saga.event.OrderEvent;
import com.saga.repository.OrderRepository;
import com.saga.repository.SagaEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaOrchestrator {

    private final OrderRepository orderRepository;
    private final SagaEventRepository sagaEventRepository;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @KafkaListener(topics = "order-events", groupId = "orchestrator-group")
    @SuppressWarnings("null")
    public void handleOrderEvent(OrderEvent event) {
        // Only process ORDER_CREATED events from the order service
        if (!"ORDER_CREATED".equals(event.getEventType())) {
            return;
        }

        log.info("Received order event: {} for order: {}", event.getEventType(), event.getOrderId());

        String sagaId = UUID.randomUUID().toString();

        // Record saga event in a separate transaction
        recordSagaEvent(event, sagaId);

        // Update order status to PAYMENT_PROCESSING (this transaction will commit)
        initiatePayment(event, sagaId);
        
        // Publish payment request after order status is committed
        publishPaymentRequest(event);
    }

    /**
     * Record saga event in database.
     *
     * @param event the order event
     * @param sagaId the saga ID
     */
    @Transactional
    @SuppressWarnings("null")
    private void recordSagaEvent(OrderEvent event, String sagaId) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(sagaId)
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status("RECEIVED")
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    @KafkaListener(topics = "payment-events", groupId = "orchestrator-group")
    @SuppressWarnings("null")
    public void handlePaymentEvent(OrderEvent event) {
        // Only process responses from payment service (PAYMENT_COMPLETED), not requests
        if (!"PAYMENT_COMPLETED".equals(event.getEventType())) {
            return;
        }

        log.info("Received payment event: {} for order: {}", event.getEventType(), event.getOrderId());

        if ("PAYMENT_COMPLETED".equals(event.getStatus())) {
            updateOrderPaymentCompleted(event);
            publishInventoryRequest(event);
        } else if ("PAYMENT_FAILED".equals(event.getStatus())) {
            updateOrderPaymentFailed(event);
        }
    }

    /**
     * Update order status to PAYMENT_COMPLETED.
     *
     * @param event the payment event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderPaymentCompleted(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        // Validate order is in expected state (PAYMENT_PROCESSING)
        if (!Order.OrderStatus.PAYMENT_PROCESSING.equals(order.getStatus())) {
            log.warn("Order {} is in unexpected state: {}. Expected: PAYMENT_PROCESSING. Skipping.", 
                event.getOrderId(), order.getStatus());
            return;
        }

        order.setStatus(Order.OrderStatus.PAYMENT_COMPLETED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForPayment(event);
    }

    /**
     * Record payment completed event in saga audit trail.
     *
     * @param event the payment event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForPayment(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    /**
     * Publish inventory request event after payment is completed.
     *
     * @param event the payment event
     */
    @SuppressWarnings("null")
    private void publishInventoryRequest(OrderEvent event) {
        OrderEvent inventoryEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType("INVENTORY_REQUESTED")
                .status("PENDING")
                .build();

        kafkaTemplate.send("inventory-events", event.getOrderId(), inventoryEvent);
        log.info("Inventory reservation requested for order: {}", event.getOrderId());
    }

    /**
     * Update order status to PAYMENT_FAILED.
     *
     * @param event the payment event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderPaymentFailed(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        order.setStatus(Order.OrderStatus.PAYMENT_FAILED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForPaymentFailure(event);
        log.error("Payment failed for order: {}", event.getOrderId());
    }

    /**
     * Record payment failed event in saga audit trail.
     *
     * @param event the payment event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForPaymentFailure(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    @KafkaListener(topics = "inventory-events", groupId = "orchestrator-group")
    @SuppressWarnings("null")
    public void handleInventoryEvent(OrderEvent event) {
        // Only process responses from inventory service (INVENTORY_RESERVED), not requests
        if (!"INVENTORY_RESERVED".equals(event.getEventType())) {
            return;
        }

        log.info("Received inventory event: {} for order: {}", event.getEventType(), event.getOrderId());

        if ("INVENTORY_RESERVED".equals(event.getStatus())) {
            updateOrderInventoryReserved(event);
            publishShipmentRequest(event);
        } else if ("INVENTORY_FAILED".equals(event.getStatus())) {
            updateOrderInventoryFailed(event);
        }
    }

    /**
     * Update order status to INVENTORY_RESERVED.
     *
     * @param event the inventory event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderInventoryReserved(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        // Validate order is in expected state (PAYMENT_COMPLETED)
        if (!Order.OrderStatus.PAYMENT_COMPLETED.equals(order.getStatus())) {
            log.warn("Order {} is in unexpected state: {}. Expected: PAYMENT_COMPLETED. Skipping.", 
                event.getOrderId(), order.getStatus());
            return;
        }

        order.setStatus(Order.OrderStatus.INVENTORY_RESERVED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForInventory(event);
    }

    /**
     * Record inventory reserved event in saga audit trail.
     *
     * @param event the inventory event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForInventory(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    /**
     * Publish shipment request event after inventory is reserved.
     *
     * @param event the inventory event
     */
    @SuppressWarnings("null")
    private void publishShipmentRequest(OrderEvent event) {
        OrderEvent shipmentEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType(OrderEvent.EventType.SHIPMENT_REQUESTED.name())
                .status("PENDING")
                .build();

        kafkaTemplate.send("shipment-events", event.getOrderId(), shipmentEvent);
        log.info("Shipment requested for order: {}", event.getOrderId());
    }

    /**
     * Update order status to INVENTORY_FAILED.
     *
     * @param event the inventory event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderInventoryFailed(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        order.setStatus(Order.OrderStatus.INVENTORY_FAILED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForInventoryFailure(event);
        log.error("Inventory reservation failed for order: {}", event.getOrderId());
    }

    /**
     * Record inventory failed event in saga audit trail.
     *
     * @param event the inventory event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForInventoryFailure(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    @KafkaListener(topics = "shipment-events", groupId = "orchestrator-group")
    @SuppressWarnings("null")
    public void handleShipmentEvent(OrderEvent event) {
        // Only process responses from shipment service (SHIPMENT_COMPLETED), not requests
        if (!"SHIPMENT_COMPLETED".equals(event.getEventType())) {
            return;
        }

        log.info("Received shipment event: {} for order: {}", event.getEventType(), event.getOrderId());

        if ("SHIPMENT_COMPLETED".equals(event.getStatus())) {
            updateOrderCompleted(event);
        } else if ("SHIPMENT_FAILED".equals(event.getStatus())) {
            updateOrderCancelled(event);
        }
    }

    /**
     * Update order status to COMPLETED.
     *
     * @param event the shipment event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderCompleted(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        // Validate order is in expected state (INVENTORY_RESERVED)
        if (!Order.OrderStatus.INVENTORY_RESERVED.equals(order.getStatus())) {
            log.warn("Order {} is in unexpected state: {}. Expected: INVENTORY_RESERVED. Skipping.", 
                event.getOrderId(), order.getStatus());
            return;
        }

        order.setStatus(Order.OrderStatus.COMPLETED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForShipment(event);
        log.info("Order completed: {}", event.getOrderId());
    }

    /**
     * Record shipment completed event in saga audit trail.
     *
     * @param event the shipment event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForShipment(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    /**
     * Update order status to CANCELLED.
     *
     * @param event the shipment event
     */
    @Transactional
    @SuppressWarnings("null")
    private void updateOrderCancelled(OrderEvent event) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping: {}", event.getOrderId());
            return;
        }

        order.setStatus(Order.OrderStatus.CANCELLED);
        orderRepository.save(order);
        
        // Record saga event
        recordSagaEventForShipmentFailure(event);
        log.error("Shipment failed for order: {}", event.getOrderId());
    }

    /**
     * Record shipment failed event in saga audit trail.
     *
     * @param event the shipment event
     */
    @SuppressWarnings("null")
    private void recordSagaEventForShipmentFailure(OrderEvent event) {
        SagaEvent sagaEvent = SagaEvent.builder()
                .sagaId(UUID.randomUUID().toString())
                .orderId(event.getOrderId())
                .eventType(event.getEventType())
                .status(event.getStatus())
                .payload(event.toString())
                .build();
        sagaEventRepository.save(sagaEvent);
    }

    /**
     * Initiate payment for an order.
     * Separated into its own transaction to ensure order status is committed before publishing event.
     *
     * @param event the order event
     * @param sagaId the saga ID
     */
    @Transactional
    @SuppressWarnings("null")
    public void initiatePayment(OrderEvent event, String sagaId) {
        Order order = orderRepository.findByOrderId(event.getOrderId()).orElse(null);
        if (order == null) {
            log.warn("Order not found, skipping payment initiation: {}", event.getOrderId());
            return;
        }

        order.setStatus(Order.OrderStatus.PAYMENT_PROCESSING);
        orderRepository.save(order);
        log.info("Order status updated to PAYMENT_PROCESSING: {}", event.getOrderId());
    }

    /**
     * Publish payment request event after order status is committed.
     * This is called after initiatePayment transaction completes.
     *
     * @param event the order event
     */
    @SuppressWarnings("null")
    public void publishPaymentRequest(OrderEvent event) {
        OrderEvent paymentEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType(OrderEvent.EventType.PAYMENT_REQUESTED.name())
                .status("PENDING")
                .build();

        kafkaTemplate.send("payment-events", event.getOrderId(), paymentEvent);
        log.info("Payment requested for order: {}", event.getOrderId());
    }
}
