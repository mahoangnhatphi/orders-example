package com.example.orderprocessing;

import java.net.URI;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
class OrderController {

    private final OrderService orders;

    OrderController(OrderService orders) {
        this.orders = orders;
    }

    @PostMapping("/orders")
    ResponseEntity<AcceptedOrder> place(@Valid @RequestBody PlaceOrder request) {
        PurchaseOrder order = orders.place(request.sku(), request.quantity());
        return ResponseEntity.accepted()
                .location(URI.create("/orders/" + order.id()))
                .body(new AcceptedOrder(order.id(), order.status()));
    }

    @GetMapping("/orders/{orderId}")
    OrderDetails get(@PathVariable("orderId") UUID orderId) {
        PurchaseOrder order = orders.get(orderId);
        return new OrderDetails(order.id(), order.sku(), order.quantity(), order.status(), order.reason());
    }

    record PlaceOrder(@NotBlank String sku, @NotNull @Min(1) Integer quantity) {
    }

    record AcceptedOrder(UUID orderId, PurchaseOrder.Status status) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record OrderDetails(UUID orderId, String sku, int quantity, PurchaseOrder.Status status,
                        PurchaseOrder.Reason reason) {
    }
}
