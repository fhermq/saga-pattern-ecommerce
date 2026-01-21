package com.saga.event;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Event representing an order-related event in the saga.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderEvent {

    private static final long serialVersionUID = 1L;

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("customer_id")
    private String customerId;

    @JsonProperty("amount")
    private BigDecimal amount;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("status")
    private String status;

    @JsonProperty("message")
    private String message;

    @JsonProperty("timestamp")
    @Builder.Default
    private LocalDateTime timestamp = LocalDateTime.now();

    @JsonProperty("version")
    @Builder.Default
    private int version = 1;

    /**
     * Event type enumeration.
     */
    public enum EventType {
        ORDER_CREATED,
        PAYMENT_REQUESTED,
        PAYMENT_COMPLETED,
        PAYMENT_FAILED,
        INVENTORY_REQUESTED,
        INVENTORY_RESERVED,
        INVENTORY_FAILED,
        SHIPMENT_REQUESTED,
        SHIPMENT_COMPLETED,
        ORDER_COMPLETED,
        ORDER_CANCELLED
    }
}
