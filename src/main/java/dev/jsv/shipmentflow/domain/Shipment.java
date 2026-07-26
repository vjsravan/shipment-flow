package dev.jsv.shipmentflow.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A shipment moving through customs.
 *
 * <p>The {@code awb} (air waybill) is the natural business key and carries a unique
 * constraint. That constraint is doing real work: it is what makes ingestion idempotent
 * when an upstream system redelivers the same shipment, rather than relying on the
 * application to remember what it has seen.
 */
@Entity
@Table(name = "shipments")
public class Shipment {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true, length = 32)
    private String awb;

    @Column(nullable = false, length = 8)
    private String origin;

    @Column(nullable = false, length = 8)
    private String destination;

    @Column(name = "declared_value", nullable = false, precision = 12, scale = 2)
    private BigDecimal declaredValue;

    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    private ShipmentStatus status;

    @Column(name = "reason_code", length = 32)
    private String reasonCode;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /** Optimistic locking: two consumers processing the same shipment must not silently overwrite each other. */
    @Version
    private Long version;

    protected Shipment() { /* JPA */ }

    public Shipment(String awb, String origin, String destination,
                    BigDecimal declaredValue, String currency) {
        this.id = UUID.randomUUID();
        this.awb = awb;
        this.origin = origin;
        this.destination = destination;
        this.declaredValue = declaredValue;
        this.currency = currency;
        this.status = ShipmentStatus.RECEIVED;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    public void transitionTo(ShipmentStatus next, String reasonCode) {
        if (this.status.isTerminal()) {
            throw new IllegalStateException(
                    "shipment %s is already %s and cannot move to %s".formatted(awb, status, next));
        }
        this.status = next;
        this.reasonCode = reasonCode;
        this.updatedAt = Instant.now();
    }

    public UUID getId() { return id; }
    public String getAwb() { return awb; }
    public String getOrigin() { return origin; }
    public String getDestination() { return destination; }
    public BigDecimal getDeclaredValue() { return declaredValue; }
    public String getCurrency() { return currency; }
    public ShipmentStatus getStatus() { return status; }
    public String getReasonCode() { return reasonCode; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
}
