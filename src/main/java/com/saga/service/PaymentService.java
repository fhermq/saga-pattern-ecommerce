package com.saga.service;

import com.saga.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;

/**
 * Service for processing payment events.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    /**
     * Process payment request event.
     *
     * @param event the payment event
     */
    @KafkaListener(topics = "payment-events", groupId = "payment-service-group")
    public void processPayment(OrderEvent event) {
        // Only process payment requests, not responses
        if (!"PAYMENT_REQUESTED".equals(event.getEventType())) {
            return;
        }

        log.info("Processing payment for order: {}", event.getOrderId());

        // Simulate payment processing
        boolean paymentSuccessful = simulatePayment(event.getAmount());

        OrderEvent responseEvent = OrderEvent.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .amount(event.getAmount())
                .eventType(OrderEvent.EventType.PAYMENT_COMPLETED.name())
                .status(paymentSuccessful ? "PAYMENT_COMPLETED" : "PAYMENT_FAILED")
                .message(paymentSuccessful ? "Payment processed successfully" : "Payment processing failed")
                .build();

        kafkaTemplate.send("payment-events", event.getOrderId(), responseEvent);
        log.info("Payment response sent: {} - {}", event.getOrderId(), responseEvent.getStatus());
    }

    /**
     * Simulate payment processing with 90% success rate.
     *
     * @param amount the payment amount
     * @return true if payment succeeds, false otherwise
     */
    private boolean simulatePayment(BigDecimal amount) {
        // Simulate payment processing with 90% success rate
        return Math.random() > 0.1;
    }
}

