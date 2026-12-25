package com.example.orderprocessing;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.TransientDataAccessResourceException;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderListenerTests {

    private static ValidatorFactory validators;

    @Mock
    private OrderProcessor processor;

    private final JsonMapper json = JsonMapper.builder().build();

    private OrderListener listener;

    @BeforeAll
    static void startValidator() {
        validators = Validation.buildDefaultValidatorFactory();
    }

    @AfterAll
    static void closeValidator() {
        validators.close();
    }

    @BeforeEach
    void setUp() {
        listener = new OrderListener(json, validators.getValidator(), processor);
    }

    @Test
    void passesAValidEventToTheProcessor() {
        OrderCreated event = newEvent();
        when(processor.process(event)).thenReturn("CONFIRMED");

        listener.receive(record(event.orderId().toString(), json.writeValueAsBytes(event)));

        verify(processor).process(event);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"eventId\":", "{}"})
    void rejectsMalformedOrIncompleteEventsBeforeProcessing(String payload) {
        var record = record(UUID.randomUUID().toString(), payload.getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> listener.receive(record))
                .isInstanceOf(OrderListener.InvalidOrderEvent.class);
        verifyNoInteractions(processor);
    }

    @Test
    void rejectsEventsWithAMismatchedKafkaKey() {
        OrderCreated event = newEvent();
        var record = record("different-order", json.writeValueAsBytes(event));

        assertThatThrownBy(() -> listener.receive(record))
                .isInstanceOf(OrderListener.InvalidOrderEvent.class);
        verifyNoInteractions(processor);
    }

    @Test
    void letsTechnicalFailuresReachTheKafkaErrorHandler() {
        OrderCreated event = newEvent();
        var failure = new TransientDataAccessResourceException("Database unavailable");
        when(processor.process(event)).thenThrow(failure);
        var record = record(event.orderId().toString(), json.writeValueAsBytes(event));

        assertThatThrownBy(() -> listener.receive(record)).isSameAs(failure);
    }

    private OrderCreated newEvent() {
        return OrderCreated.from(new PurchaseOrder(UUID.randomUUID(), "BOOK-01", 2));
    }

    private ConsumerRecord<String, byte[]> record(String key, byte[] payload) {
        return new ConsumerRecord<>(OrderCreated.TOPIC, 0, 0L, key, payload);
    }
}
