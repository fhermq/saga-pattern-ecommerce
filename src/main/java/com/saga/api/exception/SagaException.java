package com.saga.api.exception;

/**
 * Exception thrown when saga processing fails.
 */
public class SagaException extends OrderException {
    
    public SagaException(String message) {
        super("SAGA_PROCESSING_ERROR", message);
    }
    
    public SagaException(String message, Throwable cause) {
        super("SAGA_PROCESSING_ERROR", message, cause);
    }
}
