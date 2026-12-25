package com.example.orderprocessing;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
class OrderProcessor {

    private final OrderRepository orders;
    private final JdbcTemplate jdbc;

    OrderProcessor(OrderRepository orders, JdbcTemplate jdbc) {
        this.orders = orders;
        this.jdbc = jdbc;
    }

    @Transactional
    public String process(OrderCreated event) {
        try {
            jdbc.update("INSERT INTO processed_events (event_id) VALUES (?)", event.eventId().toString());
        } catch (DuplicateKeyException duplicate) {
            return "DUPLICATE";
        }

        PurchaseOrder order = orders.findById(event.orderId())
                .orElseThrow(() -> new IllegalStateException("Order does not exist: " + event.orderId()));
        if (!order.sku().equals(event.sku()) || order.quantity() != event.quantity()) {
            throw new OrderListener.InvalidOrderEvent("Event SKU or quantity differs from the stored order");
        }
        if (order.status() != PurchaseOrder.Status.PENDING) {
            return "ALREADY_" + order.status();
        }

        Integer available = jdbc.query("SELECT available FROM inventory WHERE sku = ? FOR UPDATE",
                (row, index) -> row.getInt("available"), order.sku()).stream().findFirst().orElse(null);
        if (available == null) {
            order.reject(PurchaseOrder.Reason.UNKNOWN_SKU);
        } else if (available < order.quantity()) {
            order.reject(PurchaseOrder.Reason.INSUFFICIENT_STOCK);
        } else {
            jdbc.update("UPDATE inventory SET available = available - ? WHERE sku = ?",
                    order.quantity(), order.sku());
            order.confirm();
        }

        return order.reason() == null ? order.status().name() : order.status() + "/" + order.reason();
    }
}
