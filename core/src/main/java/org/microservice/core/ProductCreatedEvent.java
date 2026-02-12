package org.microservice.core;

import java.math.BigDecimal;

public record ProductCreatedEvent(
        String productId,
        String title,
        BigDecimal price,
        Integer quantity) {
}



