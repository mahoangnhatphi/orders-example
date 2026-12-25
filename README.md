# Order processing

A Java 21 Spring Boot application accepts orders over HTTP and processes them asynchronously with Kafka and MySQL 8.4.

## Start locally

Install JDK 21 and Docker with Compose. From the project directory, run:

```powershell
docker compose up -d --wait
.\gradlew.bat bootRun
```

Use `./gradlew bootRun` on Linux or macOS. The API listens on port 8080 and MySQL is exposed locally on port 3306. Flyway creates the tables and seeds `BOOK-01` with five units. The application creates `orders.created.v1` and `orders.created.v1.DLT`, each with three partitions. The default Kafka consumer group is `inventory-handler`.

To point the application at existing services, set `DB_URL`, `DB_USER`, `DB_PASSWORD`, and `KAFKA_BOOTSTRAP_SERVERS` as needed. The Compose defaults are for local development.

MySQL uses a separate Compose data volume. Flyway creates the MySQL schema and seed data. Existing PostgreSQL rows require a separate data transfer. For a cutover that keeps the existing Kafka topics and consumer group, stop the old application, initialize MySQL with Flyway, then copy inventory, orders, processed event IDs, and outbox rows before restarting. Preserve UUIDs, outbox payload bytes, and sent timestamps so pending orders and deduplication survive the switch.

## Place and look up an order

```powershell
$body = @{ sku = 'BOOK-01'; quantity = 2 } | ConvertTo-Json
$response = Invoke-WebRequest -UseBasicParsing -Method Post -Uri http://localhost:8080/orders -ContentType application/json -Body $body
$response.StatusCode
$response.Headers['Location']
$response.Content
$orderId = [guid](($response.Content | ConvertFrom-Json).orderId)

Invoke-RestMethod "http://localhost:8080/orders/$orderId"
docker compose exec -T mysql mysql -uorders -porders -D orders -e "SELECT * FROM inventory"
```

POST returns `202 Accepted` with `orderId`, `status: PENDING`, and a `Location` header. Poll that URL for the final status. From fresh seed data, an order for two units becomes `CONFIRMED` and leaves three units available. Six units is `REJECTED` with `INSUFFICIENT_STOCK`, and an unlisted SKU is `REJECTED` with `UNKNOWN_SKU`. Blank SKUs, missing quantities, and quantities below one return `400`. A valid unknown order ID returns `404`.

For independent stock scenarios, wait for the previous order to finish and reset the sample row:

```powershell
docker compose exec -T mysql mysql -uorders -porders -D orders -e "UPDATE inventory SET available = 5 WHERE sku = 'BOOK-01'"
```

## Replay an original event

After the two-unit order is confirmed, use its `$orderId` from above to publish the original Kafka key and JSON from the outbox:

```powershell
$eventLine = docker compose exec -T mysql mysql -uorders -porders -D orders --batch --raw --skip-column-names --default-character-set=utf8mb4 -e "SELECT CONCAT(order_id, '|', CONVERT(payload USING utf8mb4)) FROM order_outbox WHERE order_id = '$orderId'"
& {
    $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $eventLine | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic orders.created.v1 --property parse.key=true --property 'key.separator=|'
}
```

The stored payload carries the same `eventId`. After the listener logs `DUPLICATE` for that ID, the order is still `CONFIRMED` and stock is still three.

## Inspect and replay a dead letter

Read the payload, key, and failure headers:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic orders.created.v1.DLT --from-beginning --timeout-ms 5000 --property print.partition=true --property print.offset=true --property print.headers=true --property print.key=true
```

Fix the failure, then save the selected JSON payload as `replay.json`. Preserve its `eventId` and use its `orderId` as the Kafka key. If a damaged record has lost its identity, recover the original payload from the outbox when the order ID is available.

```powershell
$event = Get-Content ./replay.json -Raw -Encoding UTF8 | ConvertFrom-Json
$null = [guid]::Parse($event.eventId)
$key = ([guid]::Parse($event.orderId)).ToString()
$json = $event | ConvertTo-Json -Compress
& {
    $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    "$key|$json" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic orders.created.v1 --property parse.key=true --property 'key.separator=|'
}
```

Technical failures get up to two retries at 500 ms intervals before dead-lettering. Malformed or incomplete payloads go directly to the DLT. The source offset advances after successful processing or confirmed DLT publication.

## Verify persistence and recovery

Run the integration suite with Docker running:

```powershell
.\gradlew.bat test
```

The suite starts its own Kafka and MySQL containers. It covers API validation, confirmation and both rejection reasons, duplicate events, competing orders on three partitions, duplicate processing attempts for the same order, a rollback followed by retry, retry exhaustion and DLT replay, malformed messages, and a failed outbox update after Kafka acknowledges the send.

For a manual crash check, put a debugger breakpoint in `OutboxPublisher.publishNext` on the update that sets `sent_at`, just after the Kafka acknowledgment. With fresh stock, place an order for two units, terminate the application at the breakpoint, then restart it with the databases and broker still running. MySQL rolls back the interrupted outbox claim. The restarted publisher sends the same stored payload and marks it sent. The final stock is three whether the consumer processed the first copy before the crash or processes it after restart.

The consumer claims the unique `eventId`, reads the SKU inventory with `SELECT ... FOR UPDATE`, and updates stock and order status in one InnoDB transaction. A consumer processing the same SKU waits for the row lock and then checks the current stock, which prevents overselling across partitions. An optimistic version check rolls back the transaction if another consumer already updated the same order. Kafka can redeliver after a crash between the database commit and the offset commit, so the duplicate check lives in MySQL. [MySQL transaction isolation](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)

The outbox publisher claims a pending row with an `UPDATE` and records the acknowledgment in the same transaction. If the publisher stops before commit, InnoDB rolls back the claim and the next send uses the same stored event.

Kafka retry and dead-letter handling follow the [Spring Kafka reference](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html).
