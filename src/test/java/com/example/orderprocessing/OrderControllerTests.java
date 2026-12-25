package com.example.orderprocessing;

import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class OrderControllerTests {

    private static final UUID ORDER_ID = UUID.fromString("308f1d40-921c-4e5b-b826-6575b788f210");

    @Mock
    private OrderService orders;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new OrderController(orders)).build();
    }

    @ParameterizedTest
    @CsvSource({"BOOK-01, 2", "BOOK-01, 6", "MISSING-SKU, 1"})
    void acceptsValidOrdersAndReturnsTheirLocation(String sku, int quantity) throws Exception {
        when(orders.place(sku, quantity)).thenReturn(new PurchaseOrder(ORDER_ID, sku, quantity));

        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"sku":"%s","quantity":%d}
                                """.formatted(sku, quantity)))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "/orders/" + ORDER_ID))
                .andExpect(jsonPath("$.orderId").value(ORDER_ID.toString()))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"sku\":\"  \",\"quantity\":1}",
            "{\"sku\":\"BOOK-01\"}",
            "{\"sku\":\"BOOK-01\",\"quantity\":0}"
    })
    void rejectsInvalidRequestsBeforeCallingTheService(String body) throws Exception {
        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(orders);
    }

    @Test
    void returnsConfirmedOrderDetailsWithoutAReason() throws Exception {
        PurchaseOrder order = new PurchaseOrder(ORDER_ID, "BOOK-01", 2);
        order.confirm();
        when(orders.get(ORDER_ID)).thenReturn(order);

        mvc.perform(get("/orders/{orderId}", ORDER_ID))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value(ORDER_ID.toString()))
                .andExpect(jsonPath("$.sku").value("BOOK-01"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.status").value("CONFIRMED"))
                .andExpect(jsonPath("$.reason").doesNotExist());
    }

    @ParameterizedTest
    @CsvSource({"BOOK-01, 6, INSUFFICIENT_STOCK", "MISSING-SKU, 1, UNKNOWN_SKU"})
    void returnsRejectedOrderDetailsWithTheReason(String sku, int quantity, PurchaseOrder.Reason reason)
            throws Exception {
        PurchaseOrder order = new PurchaseOrder(ORDER_ID, sku, quantity);
        order.reject(reason);
        when(orders.get(ORDER_ID)).thenReturn(order);

        mvc.perform(get("/orders/{orderId}", ORDER_ID))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value(ORDER_ID.toString()))
                .andExpect(jsonPath("$.sku").value(sku))
                .andExpect(jsonPath("$.quantity").value(quantity))
                .andExpect(jsonPath("$.status").value("REJECTED"))
                .andExpect(jsonPath("$.reason").value(reason.name()));
    }

    @Test
    void returnsNotFoundForAnUnknownOrder() throws Exception {
        when(orders.get(ORDER_ID)).thenThrow(new ResponseStatusException(HttpStatus.NOT_FOUND));

        mvc.perform(get("/orders/{orderId}", ORDER_ID))
                .andExpect(status().isNotFound());
    }
}
