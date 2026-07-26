package dev.jsv.shipmentflow.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * An event that exhausted its retries, persisted so operators can see and replay it.
 *
 * <p>A DLT topic alone is not an answer — it is a queue nobody looks at. Landing the
 * record in the database puts it behind the same REST API as everything else, which is
 * what turns "something failed overnight" into a list an operator can work through.
 */
@Entity
@Table(name = "dead_letters")
public class DeadLetterRecord {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Column(nullable = false, length = 32)
    private String awb;

    @Column(name = "event_type", nullable = false, length = 64)
    private String eventType;

    @Column(columnDefinition = "text")
    private String payload;

    @Column(columnDefinition = "text")
    private String reason;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    protected DeadLetterRecord() { /* JPA */ }

    public DeadLetterRecord(UUID eventId, String awb, String eventType, String payload, String reason) {
        this.eventId = eventId;
        this.awb = awb;
        this.eventType = eventType;
        this.payload = payload;
        this.reason = reason;
        this.failedAt = Instant.now();
    }

    public UUID getEventId() { return eventId; }
    public String getAwb() { return awb; }
    public String getEventType() { return eventType; }
    public String getPayload() { return payload; }
    public String getReason() { return reason; }
    public Instant getFailedAt() { return failedAt; }
}
