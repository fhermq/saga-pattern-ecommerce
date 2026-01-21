package com.saga.api.exception;

/**
 * Exception thrown when order data is invalid.
 */
public class InvalidOrderException extends OrderException {
    
    public InvalidOrderException(String message) {
        super("INVALID_ORDER", message);
    }
    
    public InvalidOrderException(String message, Throwable cause) {
        super("INVALID_ORDER", message, cause);
    }
}
