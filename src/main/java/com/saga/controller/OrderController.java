package com.saga.controller;

import com.saga.api.dto.CreateOrderRequest;
import com.saga.api.dto.OrderResponse;
import com.saga.domain.Order;
import com.saga.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * REST controller for order management.
 */
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final OrderService orderService;

    /**
     * Create a new order.
     *
     * @param request the create order request
     * @return the created order response
     */
    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @RequestBody @Valid CreateOrderRequest request) {
        
        log.info("Creating order for customer: {} with amount: {}", 
            request.getCustomerId(), request.getAmount());
        
        Order order = orderService.createOrder(request.getCustomerId(), request.getAmount());
        
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(OrderResponse.from(order));
    }

    /**
     * Get order by ID.
     *
     * @param orderId the order ID
     * @return the order response
     */
    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String orderId) {
        log.info("Fetching order: {}", orderId);
        
        Order order = orderService.getOrder(orderId);
        
        return ResponseEntity.ok(OrderResponse.from(order));
    }
}

