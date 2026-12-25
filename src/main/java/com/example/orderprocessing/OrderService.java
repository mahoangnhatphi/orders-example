package com.example.orderprocessing;

import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
class OrderService {

    private final OrderRepository orders;
    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    OrderService(OrderRepository orders, JdbcTemplate jdbc, ObjectMapper json) {
        this.orders = orders;
        this.jdbc = jdbc;
        this.json = json;
    }

    @Transactional
    public PurchaseOrder place(String sku, int quantity) {
        PurchaseOrder order = new PurchaseOrder(UUID.randomUUID(), sku, quantity);
        OrderCreated event = OrderCreated.from(order);
        // Flush the order before the JDBC insert checks its foreign key.
        orders.saveAndFlush(order);
        jdbc.update("INSERT INTO order_outbox (event_id, order_id, payload) VALUES (?, ?, ?)",
                event.eventId().toString(), event.orderId().toString(), json.writeValueAsBytes(event));
        return order;
    }

    @Transactional(readOnly = true)
    public PurchaseOrder get(UUID id) {
        return orders.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
