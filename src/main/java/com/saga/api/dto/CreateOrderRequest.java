package com.saga.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Request DTO for creating an order.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class CreateOrderRequest {
    
    @JsonProperty("customer_id")
    @NotBlank(message = "Customer ID is required")
    private String customerId;
    
    @JsonProperty("amount")
    @Positive(message = "Amount must be greater than zero")
    private BigDecimal amount;
}
