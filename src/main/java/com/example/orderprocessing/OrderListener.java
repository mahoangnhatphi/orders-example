package com.example.orderprocessing;

import java.nio.ByteBuffer;

import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
class OrderListener {

    private static final Logger log = LoggerFactory.getLogger(OrderListener.class);

    private final ObjectMapper json;
    private final Validator validator;
    private final OrderProcessor processor;

    OrderListener(ObjectMapper json, Validator validator, OrderProcessor processor) {
        this.json = json;
        this.validator = validator;
        this.processor = processor;
    }

    @KafkaListener(id = "order-created", idIsGroup = false, topics = OrderCreated.TOPIC, concurrency = "3")
    void receive(ConsumerRecord<String, byte[]> record) {
        Header header = record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT);
        int attempt = header == null ? 1 : ByteBuffer.wrap(header.value()).getInt();
        OrderCreated event = null;
        try {
            event = decode(record.value());
            if (event == null || !validator.validate(event).isEmpty()) {
                throw new InvalidOrderEvent("Missing or invalid OrderCreated fields");
            }
            if (!event.orderId().toString().equals(record.key())) {
                throw new InvalidOrderEvent("Kafka key must match the event orderId");
            }
            String result = processor.process(event);
            log.info("eventId={} orderId={} attempt={} result={}",
                    event.eventId(), event.orderId(), attempt, result);
        } catch (RuntimeException failure) {
            log.warn("eventId={} orderId={} attempt={} result=FAILED error={}",
                    event == null ? null : event.eventId(), event == null ? record.key() : event.orderId(),
                    attempt, failure.toString());
            throw failure;
        }
    }

    private OrderCreated decode(byte[] payload) {
        if (payload == null) {
            throw new InvalidOrderEvent("OrderCreated payload is required");
        }
        try {
            return json.readValue(payload, OrderCreated.class);
        } catch (JacksonException failure) {
            throw new InvalidOrderEvent("Invalid OrderCreated JSON", failure);
        }
    }

    static class InvalidOrderEvent extends RuntimeException {

        InvalidOrderEvent(String message) {
            super(message);
        }

        InvalidOrderEvent(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
