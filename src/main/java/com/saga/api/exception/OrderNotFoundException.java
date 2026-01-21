package com.saga.api.exception;

/**
 * Exception thrown when an order is not found.
 */
public class OrderNotFoundException extends OrderException {
    
    public OrderNotFoundException(String orderId) {
        super("ORDER_NOT_FOUND", String.format("Order not found with ID: %s", orderId));
    }
}
