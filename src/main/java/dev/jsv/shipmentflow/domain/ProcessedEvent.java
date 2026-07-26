package dev.jsv.shipmentflow.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * Durable record that an event has already been handled.
 *
 * <p>This is the idempotency guard, and it lives in Postgres rather than in memory on
 * purpose. Redelivery most often happens after a crash or a consumer-group rebalance —
 * precisely when an in-process cache is empty — so an in-memory dedupe set passes tests
 * and fails in production.
 *
 * <p>Written in the same transaction as the state change it guards, so the two cannot
 * diverge.
 */
@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "shipment_id", nullable = false)
    private UUID shipmentId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedEvent() { /* JPA */ }

    public ProcessedEvent(UUID eventId, UUID shipmentId) {
        this.eventId = eventId;
        this.shipmentId = shipmentId;
        this.processedAt = Instant.now();
    }

    public UUID getEventId() { return eventId; }
    public UUID getShipmentId() { return shipmentId; }
    public Instant getProcessedAt() { return processedAt; }
}
