CREATE TABLE orders (
    id CHAR(36) PRIMARY KEY,
    sku LONGTEXT NOT NULL CHECK (TRIM(sku) <> ''),
    quantity INT NOT NULL CHECK (quantity > 0),
    version BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL,
    reason VARCHAR(32),
    CHECK (
        (status IN ('PENDING', 'CONFIRMED') AND reason IS NULL)
        OR (status = 'REJECTED' AND reason IS NOT NULL
            AND reason IN ('UNKNOWN_SKU', 'INSUFFICIENT_STOCK'))
    )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE inventory (
    sku VARCHAR(512) PRIMARY KEY,
    available INT NOT NULL CHECK (available >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE processed_events (
    event_id CHAR(36) PRIMARY KEY
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE order_outbox (
    event_id CHAR(36) PRIMARY KEY,
    order_id CHAR(36) NOT NULL,
    payload LONGBLOB NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    sent_at DATETIME(6),
    claim_token CHAR(36),
    FOREIGN KEY (order_id) REFERENCES orders(id),
    UNIQUE INDEX order_outbox_claim_idx (claim_token),
    INDEX order_outbox_pending_idx (sent_at, created_at, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

INSERT INTO inventory (sku, available) VALUES ('BOOK-01', 5);
