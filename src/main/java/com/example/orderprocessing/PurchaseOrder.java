package com.example.orderprocessing;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "orders")
class PurchaseOrder {

    enum Status { PENDING, CONFIRMED, REJECTED }

    enum Reason { UNKNOWN_SKU, INSUFFICIENT_STOCK }

    @Id
    @JdbcTypeCode(SqlTypes.CHAR)
    @Column(length = 36)
    private UUID id;

    @Version
    private Long version;

    @Column(nullable = false, columnDefinition = "longtext")
    private String sku;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(nullable = false, length = 16)
    private Status status;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(length = 32)
    private Reason reason;

    protected PurchaseOrder() {
    }

    PurchaseOrder(UUID id, String sku, int quantity) {
        this.id = id;
        this.sku = sku;
        this.quantity = quantity;
        this.status = Status.PENDING;
    }

    UUID id() {
        return id;
    }

    String sku() {
        return sku;
    }

    int quantity() {
        return quantity;
    }

    Status status() {
        return status;
    }

    Reason reason() {
        return reason;
    }

    void confirm() {
        status = Status.CONFIRMED;
    }

    void reject(Reason reason) {
        this.reason = reason;
        status = Status.REJECTED;
    }
}
