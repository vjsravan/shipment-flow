package dev.jsv.shipmentflow.messaging;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/**
 * The event published when a shipment needs processing.
 *
 * <p>Two fields exist purely for operability and are worth calling out:
 *
 * <p>{@code eventId} is the deduplication handle. Kafka guarantees at-least-once
 * delivery, so a consumer that assumes each message arrives once is wrong the first time
 * a rebalance happens mid-batch. The id is what makes the consumer idempotent.
 *
 * <p>{@code awb} is the partition key. Kafka orders within a partition, never across
 * them — keying by AWB is what guarantees that two events for the same shipment are
 * processed in order, which a round-robin key would silently break.
 */
public record ShipmentEvent(
        UUID eventId,
        UUID shipmentId,
        String awb,
        String eventType,
        String payload,
        Instant occurredAt
) {

    @JsonCreator
    public ShipmentEvent(
            @JsonProperty("eventId") UUID eventId,
            @JsonProperty("shipmentId") UUID shipmentId,
            @JsonProperty("awb") String awb,
            @JsonProperty("eventType") String eventType,
            @JsonProperty("payload") String payload,
            @JsonProperty("occurredAt") Instant occurredAt) {
        this.eventId = eventId == null ? UUID.randomUUID() : eventId;
        this.shipmentId = shipmentId;
        this.awb = awb;
        this.eventType = eventType;
        this.payload = payload;
        this.occurredAt = occurredAt == null ? Instant.now() : occurredAt;
    }

    public static ShipmentEvent received(UUID shipmentId, String awb, String payload) {
        return new ShipmentEvent(UUID.randomUUID(), shipmentId, awb, "SHIPMENT_RECEIVED", payload, Instant.now());
    }

    /** Kafka partition key — see the class comment on why this must be the AWB. */
    public String partitionKey() {
        return awb;
    }
}
