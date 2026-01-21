package com.saga.service;

import com.saga.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @KafkaListener(topics = "inventory-events", groupId = "inventory-service-group")
    public void reserveInventory(OrderEvent event) {
        // Only process inventory requests, not responses
        if (!"INVENTORY_REQUESTED".equals(event.getEventType())) {
            return;
        }

        log.info("Reserving inventory for order: {}", event.getOrderId());

        // Simulate inventory reservation
        boolean inventoryAvailable = simulateInventoryCheck();

        OrderEvent responseEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType(OrderEvent.EventType.INVENTORY_RESERVED.name())
                .status(inventoryAvailable ? "INVENTORY_RESERVED" : "INVENTORY_FAILED")
                .message(inventoryAvailable ? "Inventory reserved successfully" : "Inventory not available")
                .build();

        kafkaTemplate.send("inventory-events", event.getOrderId(), responseEvent);
        log.info("Inventory response sent: {} - {}", event.getOrderId(), responseEvent.getStatus());
    }

    private boolean simulateInventoryCheck() {
        // Simulate inventory check with 85% success rate
        return Math.random() > 0.15;
    }
}
