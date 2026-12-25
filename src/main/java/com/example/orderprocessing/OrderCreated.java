package com.example.orderprocessing;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

record OrderCreated(
        @NotNull UUID eventId,
        @NotNull @Pattern(regexp = "OrderCreated") String eventType,
        @NotNull UUID orderId,
        @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING) Instant occurredAt,
        @NotBlank String sku,
        @NotNull @Min(1) Integer quantity) {

    static final String TOPIC = "orders.created.v1";
    static final String DLT = TOPIC + ".DLT";

    static OrderCreated from(PurchaseOrder order) {
        return new OrderCreated(UUID.randomUUID(), "OrderCreated", order.id(), Instant.now(),
                order.sku(), order.quantity());
    }
}
