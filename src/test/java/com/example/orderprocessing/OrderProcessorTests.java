package com.example.orderprocessing;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentMatchers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderProcessorTests {

    @Mock
    private OrderRepository orders;

    @Mock
    private JdbcTemplate jdbc;

    @InjectMocks
    private OrderProcessor processor;

    @Test
    void confirmsAnOrderWhenLockedStockEqualsTheRequestedQuantity() {
        var order = new PurchaseOrder(UUID.randomUUID(), "BOOK-01", 2);
        OrderCreated event = findOrder(order);
        givenLockedStock(order.sku(), List.of(2));

        assertThat(processor.process(event)).isEqualTo("CONFIRMED");
        assertThat(order.status()).isEqualTo(PurchaseOrder.Status.CONFIRMED);
        assertThat(order.reason()).isNull();
        verify(jdbc).update(startsWith("UPDATE inventory"), eq(2), eq(order.sku()));
        verifyClaim(event);
    }

    @ParameterizedTest
    @CsvSource({"BOOK-01, 6, 5, INSUFFICIENT_STOCK", "MISSING-SKU, 1, , UNKNOWN_SKU"})
    void rejectsAnOrderWhenStockIsInsufficientOrMissing(String sku, int quantity, Integer stock,
                                                          PurchaseOrder.Reason reason) {
        var order = new PurchaseOrder(UUID.randomUUID(), sku, quantity);
        OrderCreated event = findOrder(order);
        givenLockedStock(sku, stock == null ? List.of() : List.of(stock));

        assertThat(processor.process(event)).isEqualTo("REJECTED/" + reason);
        assertThat(order.status()).isEqualTo(PurchaseOrder.Status.REJECTED);
        assertThat(order.reason()).isEqualTo(reason);
        verifyClaim(event);
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void skipsAnEventWhenItsIdHasAlreadyBeenClaimed() {
        var order = new PurchaseOrder(UUID.randomUUID(), "BOOK-01", 2);
        OrderCreated event = OrderCreated.from(order);
        when(jdbc.update(startsWith("INSERT INTO processed_events"), eq(event.eventId().toString())))
                .thenThrow(new DuplicateKeyException("Event already claimed"));

        assertThat(processor.process(event)).isEqualTo("DUPLICATE");
        verifyNoInteractions(orders);
        verifyClaim(event);
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void skipsAnotherEventForAnAlreadyConfirmedOrder() {
        var order = new PurchaseOrder(UUID.randomUUID(), "BOOK-01", 2);
        order.confirm();
        OrderCreated event = findOrder(order);

        assertThat(processor.process(event)).isEqualTo("ALREADY_CONFIRMED");
        verifyClaim(event);
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void propagatesTechnicalFailuresWithTheOrderStillPending() {
        var order = new PurchaseOrder(UUID.randomUUID(), "BOOK-01", 2);
        OrderCreated event = findOrder(order);
        givenLockedStock(order.sku(), List.of(5));
        var failure = new TransientDataAccessResourceException("Database unavailable");
        when(jdbc.update(startsWith("UPDATE inventory"), eq(2), eq(order.sku()))).thenThrow(failure);

        assertThatThrownBy(() -> processor.process(event)).isSameAs(failure);
        assertThat(order.status()).isEqualTo(PurchaseOrder.Status.PENDING);
        assertThat(order.reason()).isNull();
    }

    private OrderCreated findOrder(PurchaseOrder order) {
        OrderCreated event = OrderCreated.from(order);
        when(jdbc.update(startsWith("INSERT INTO processed_events"), eq(event.eventId().toString()))).thenReturn(1);
        when(orders.findById(order.id())).thenReturn(Optional.of(order));
        return event;
    }

    private void givenLockedStock(String sku, List<Integer> stock) {
        when(jdbc.query(eq("SELECT available FROM inventory WHERE sku = ? FOR UPDATE"),
                ArgumentMatchers.<RowMapper<Integer>>any(), eq(sku))).thenReturn(stock);
    }

    private void verifyClaim(OrderCreated event) {
        verify(jdbc).update(startsWith("INSERT INTO processed_events"), eq(event.eventId().toString()));
    }
}
