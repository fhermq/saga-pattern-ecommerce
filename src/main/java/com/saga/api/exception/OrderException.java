package com.saga.api.exception;

/**
 * Base exception for order-related errors.
 */
public abstract class OrderException extends RuntimeException {
    
    private final String errorCode;
    
    public OrderException(String errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }
    
    public OrderException(String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
    }
    
    public String getErrorCode() {
        return errorCode;
    }
}
