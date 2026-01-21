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
public class ShipmentService {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @KafkaListener(topics = "shipment-events", groupId = "shipment-service-group")
    public void shipOrder(OrderEvent event) {
        // Only process shipment requests, not responses
        if (!"SHIPMENT_REQUESTED".equals(event.getEventType())) {
            return;
        }

        log.info("Shipping order: {}", event.getOrderId());

        // Simulate shipment processing
        boolean shipmentSuccessful = simulateShipment();

        OrderEvent responseEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType(OrderEvent.EventType.SHIPMENT_COMPLETED.name())
                .status(shipmentSuccessful ? "SHIPMENT_COMPLETED" : "SHIPMENT_FAILED")
                .message(shipmentSuccessful ? "Order shipped successfully" : "Shipment failed")
                .build();

        kafkaTemplate.send("shipment-events", event.getOrderId(), responseEvent);
        log.info("Shipment response sent: {} - {}", event.getOrderId(), responseEvent.getStatus());
    }

    private boolean simulateShipment() {
        // Simulate shipment with 95% success rate
        return Math.random() > 0.05;
    }
}
