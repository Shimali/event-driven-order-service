package com.shimali.orderservice.dto;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank String customerId,
        @NotBlank String productId,
        @Positive int quantity,
        @NotNull @DecimalMin("0.01") BigDecimal totalAmount
) {}
