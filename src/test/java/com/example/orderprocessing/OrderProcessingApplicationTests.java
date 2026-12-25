package com.example.orderprocessing;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderProcessingApplicationTests {

    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.1");

    @DynamicPropertySource
    static void services(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", MYSQL::getJdbcUrl);
        properties.add("spring.datasource.username", MYSQL::getUsername);
        properties.add("spring.datasource.password", MYSQL::getPassword);
        properties.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @MockitoSpyBean
    JdbcTemplate jdbc;

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    @Autowired
    ObjectMapper json;

    @Value("${local.server.port}")
    int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final AtomicInteger attempts = new AtomicInteger();

    @BeforeEach
    void resetStock() {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM order_outbox WHERE sent_at IS NULL", Integer.class)).isZero());
        jdbc.update("UPDATE inventory SET available = 5 WHERE sku = 'BOOK-01'");
    }


    @Test
    void acceptsOrdersAndDeductsStockOnlyOnceAfterKafkaRedelivery() throws Exception {
        UUID orderId = place("BOOK-01", 2);
        awaitStatus(orderId, "CONFIRMED");
        byte[] payload = outboxPayload(orderId);
        OrderCreated original = json.readValue(payload, OrderCreated.class);

        kafka.send(OrderCreated.TOPIC, orderId.toString(), payload).get(10, TimeUnit.SECONDS);
        awaitReplayBarrier(original);

        JsonNode order = get(orderId);
        assertThat(order.path("orderId").asString()).isEqualTo(orderId.toString());
        assertThat(order.path("sku").asString()).isEqualTo("BOOK-01");
        assertThat(order.path("quantity").asInt()).isEqualTo(2);
        assertThat(order.path("status").asString()).isEqualTo("CONFIRMED");
        assertThat(order.has("reason")).isFalse();
        assertThat(processed(original.eventId())).isEqualTo(1);
        assertThat(stock()).isEqualTo(3);
    }

    @Test
    void rejectsInsufficientStockWithoutChangingInventory() throws Exception {
        UUID orderId = place("BOOK-01", 6);
        awaitStatus(orderId, "REJECTED");
        assertThat(get(orderId).path("reason").asString()).isEqualTo("INSUFFICIENT_STOCK");
        assertThat(stock()).isEqualTo(5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"MISSING", "book-01", "BOOK-01 "})
    void rejectsUnknownSkuWithoutChangingInventory(String sku) throws Exception {
        UUID orderId = place(sku, 1);
        awaitStatus(orderId, "REJECTED");
        assertThat(get(orderId).path("reason").asString()).isEqualTo("UNKNOWN_SKU");
        assertThat(stock()).isEqualTo(5);
    }

    @Test
    void validatesRequestsAndReturnsNotFoundForUnknownOrderIds() throws Exception {
        assertThat(post("""
                {"sku":"  ","quantity":1}
                """).statusCode()).isEqualTo(400);
        assertThat(post("""
                {"sku":"BOOK-01"}
                """).statusCode()).isEqualTo(400);
        assertThat(post("""
                {"sku":"BOOK-01","quantity":0}
                """).statusCode()).isEqualTo(400);
        assertThat(getResponse(UUID.randomUUID()).statusCode()).isEqualTo(404);
    }

    @Test
    void threeKafkaPartitionsCannotOversellTheSameSku() throws Exception {
        var events = List.of(pendingEvent(4), pendingEvent(4), pendingEvent(4));
        var sends = new ArrayList<CompletableFuture<?>>();
        for (int partition = 0; partition < events.size(); partition++) {
            OrderCreated event = events.get(partition);
            sends.add(kafka.send(OrderCreated.TOPIC, partition, event.orderId().toString(),
                    json.writeValueAsBytes(event)));
        }
        for (var send : sends) {
            send.get(10, TimeUnit.SECONDS);
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var statuses = new ArrayList<String>();
            for (OrderCreated event : events) {
                statuses.add(get(event.orderId()).path("status").asString());
            }
            assertThat(statuses).containsExactlyInAnyOrder("CONFIRMED", "REJECTED", "REJECTED");
        });
        assertThat(stock()).isEqualTo(1);
    }

    @Test
    void distinctEventsForOneOrderCannotDeductStockTwice() throws Exception {
        OrderCreated first = pendingEvent(2);
        var second = new OrderCreated(UUID.randomUUID(), first.eventType(), first.orderId(),
                Instant.now(), first.sku(), first.quantity());
        String key = first.orderId().toString();

        var firstSend = kafka.send(OrderCreated.TOPIC, 0, key, json.writeValueAsBytes(first));
        var secondSend = kafka.send(OrderCreated.TOPIC, 1, key, json.writeValueAsBytes(second));
        firstSend.get(10, TimeUnit.SECONDS);
        secondSend.get(10, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(processed(first.eventId())).isEqualTo(1);
            assertThat(processed(second.eventId())).isEqualTo(1);
        });
        assertThat(get(first.orderId()).path("status").asString()).isEqualTo("CONFIRMED");
        assertThat(stock()).isEqualTo(3);
    }

    @Test
    void retriesAfterARolledBackInventoryTransaction() throws Exception {
        failInventoryUpdates(1);
        UUID orderId = place("BOOK-01", 2);

        awaitStatus(orderId, "CONFIRMED");

        assertThat(attempts.get()).isEqualTo(2);
        OrderCreated original = json.readValue(outboxPayload(orderId), OrderCreated.class);
        assertThat(processed(original.eventId())).isEqualTo(1);
        assertThat(stock()).isEqualTo(3);
    }

    @Test
    void sendsExhaustedTechnicalFailuresToDltAndCanReplayAfterRepair() throws Exception {
        failInventoryUpdates(3);
        UUID orderId = place("BOOK-01", 2);
        byte[] payload = outboxPayload(orderId);
        OrderCreated original = json.readValue(payload, OrderCreated.class);

        readRecords(OrderCreated.DLT, orderId.toString(), payload, 1);

        assertThat(attempts.get()).isEqualTo(3);
        assertThat(get(orderId).path("status").asString()).isEqualTo("PENDING");
        assertThat(processed(original.eventId())).isZero();
        assertThat(stock()).isEqualTo(5);

        kafka.send(OrderCreated.TOPIC, orderId.toString(), payload).get(10, TimeUnit.SECONDS);
        awaitStatus(orderId, "CONFIRMED");
        assertThat(processed(original.eventId())).isEqualTo(1);
        assertThat(stock()).isEqualTo(3);
    }

    @Test
    void sendsBrokenAndIncompleteJsonToDltAndContinuesOnTheSamePartition() throws Exception {
        OrderCreated valid = pendingEvent(2);
        String key = valid.orderId().toString();
        byte[] broken = ("{" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        byte[] incomplete = json.writeValueAsBytes(Map.of("orderId", key));

        kafka.send(OrderCreated.TOPIC, 0, key, broken).get(10, TimeUnit.SECONDS);
        kafka.send(OrderCreated.TOPIC, 0, key, incomplete).get(10, TimeUnit.SECONDS);
        kafka.send(OrderCreated.TOPIC, 0, key, json.writeValueAsBytes(valid)).get(10, TimeUnit.SECONDS);

        awaitStatus(valid.orderId(), "CONFIRMED");
        readRecords(OrderCreated.DLT, key, broken, 1);
        readRecords(OrderCreated.DLT, key, incomplete, 1);
        assertThat(stock()).isEqualTo(3);
    }

    @Test
    void resendsTheSameEventWhenMarkingTheOutboxRowSentFailsAfterKafkaAcknowledges() throws Exception {
        doAnswer(invocation -> failAfterUpdate(invocation, 1))
                .when(jdbc).update(startsWith("UPDATE order_outbox SET sent_at"), anyString());
        UUID orderId = place("BOOK-01", 2);
        byte[] payload = outboxPayload(orderId);
        OrderCreated original = json.readValue(payload, OrderCreated.class);

        var copies = readRecords(OrderCreated.TOPIC, orderId.toString(), payload, 2);
        assertThat(copies.get(0).offset()).isLessThan(copies.get(1).offset());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT sent_at IS NOT NULL FROM order_outbox WHERE event_id = ?", Boolean.class,
                original.eventId().toString())).isTrue());
        awaitReplayBarrier(original);
        awaitStatus(orderId, "CONFIRMED");

        assertThat(attempts.get()).isEqualTo(2);
        assertThat(processed(original.eventId())).isEqualTo(1);
        assertThat(stock()).isEqualTo(3);
    }

    private UUID place(String sku, int quantity) throws Exception {
        var response = post(json.writeValueAsString(Map.of("sku", sku, "quantity", quantity)));
        assertThat(response.statusCode()).isEqualTo(202);
        JsonNode accepted = json.readTree(response.body());
        assertThat(accepted.path("status").asString()).isEqualTo("PENDING");
        UUID orderId = UUID.fromString(accepted.path("orderId").asString());
        assertThat(response.headers().firstValue("Location")).hasValue("/orders/" + orderId);
        return orderId;
    }

    private HttpResponse<String> post(String body) throws Exception {
        var request = HttpRequest.newBuilder(uri("/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getResponse(UUID orderId) throws Exception {
        var request = HttpRequest.newBuilder(uri("/orders/" + orderId)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode get(UUID orderId) throws Exception {
        var response = getResponse(orderId);
        assertThat(response.statusCode()).isEqualTo(200);
        return json.readTree(response.body());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private void awaitStatus(UUID orderId, String status) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get(orderId).path("status").asString()).isEqualTo(status));
    }

    private OrderCreated pendingEvent(int quantity) {
        UUID orderId = UUID.randomUUID();
        jdbc.update("INSERT INTO orders (id, sku, quantity, status) VALUES (?, 'BOOK-01', ?, 'PENDING')",
                orderId.toString(), quantity);
        return new OrderCreated(UUID.randomUUID(), "OrderCreated", orderId, Instant.now(), "BOOK-01", quantity);
    }

    private byte[] outboxPayload(UUID orderId) {
        return jdbc.queryForObject("SELECT payload FROM order_outbox WHERE order_id = ?", byte[].class, orderId.toString());
    }

    private void awaitReplayBarrier(OrderCreated original) throws Exception {
        // A later event with the same key proves the earlier copies have passed through the listener.
        var barrier = new OrderCreated(UUID.randomUUID(), original.eventType(), original.orderId(),
                Instant.now(), original.sku(), original.quantity());
        kafka.send(OrderCreated.TOPIC, barrier.orderId().toString(), json.writeValueAsBytes(barrier))
                .get(10, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(processed(barrier.eventId())).isEqualTo(1));
    }

    private List<ConsumerRecord<String, byte[]>> readRecords(String topic, String key, byte[] payload, int count) {
        var matches = new ArrayList<ConsumerRecord<String, byte[]>>();
        var settings = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (var consumer = new KafkaConsumer<>(settings, new StringDeserializer(), new ByteArrayDeserializer())) {
            var partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1),
                    new TopicPartition(topic, 2));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Instant deadline = Instant.now().plusSeconds(30);
            while (matches.size() < count && Instant.now().isBefore(deadline)) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    if (key.equals(record.key()) && Arrays.equals(record.value(), payload)) {
                        matches.add(record);
                    }
                }
            }
        }
        assertThat(matches).hasSize(count);
        return matches;
    }

    private int stock() {
        return jdbc.queryForObject("SELECT available FROM inventory WHERE sku = 'BOOK-01'", Integer.class);
    }

    private int processed(UUID eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE event_id = ?", Integer.class, eventId.toString());
    }

    private void failInventoryUpdates(int failures) {
        doAnswer(invocation -> failAfterUpdate(invocation, failures))
                .when(jdbc).update(startsWith("UPDATE inventory"), anyInt(), anyString());
    }

    private Object failAfterUpdate(InvocationOnMock invocation, int failures) throws Throwable {
        Object result = invocation.callRealMethod();
        if (attempts.incrementAndGet() <= failures) {
            throw new TransientDataAccessResourceException("Injected failure after executing the real SQL update");
        }
        return result;
    }
}
