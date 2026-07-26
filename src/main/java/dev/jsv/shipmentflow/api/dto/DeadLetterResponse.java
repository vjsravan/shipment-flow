package dev.jsv.shipmentflow.api.dto;

import dev.jsv.shipmentflow.domain.DeadLetterRecord;
import java.time.Instant;
import java.util.UUID;

public record DeadLetterResponse(
        UUID eventId,
        String awb,
        String eventType,
        String payload,
        String reason,
        Instant failedAt
) {
    public static DeadLetterResponse from(DeadLetterRecord d) {
        return new DeadLetterResponse(
                d.getEventId(), d.getAwb(), d.getEventType(),
                d.getPayload(), d.getReason(), d.getFailedAt());
    }
}
