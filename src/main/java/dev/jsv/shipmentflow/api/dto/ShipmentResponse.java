package dev.jsv.shipmentflow.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import dev.jsv.shipmentflow.domain.Shipment;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ShipmentResponse(
        UUID id,
        String awb,
        String origin,
        String destination,
        BigDecimal declaredValue,
        String currency,
        String status,
        String reasonCode,
        Instant createdAt,
        Instant updatedAt
) {
    public static ShipmentResponse from(Shipment s) {
        return new ShipmentResponse(
                s.getId(), s.getAwb(), s.getOrigin(), s.getDestination(),
                s.getDeclaredValue(), s.getCurrency(), s.getStatus().name(),
                s.getReasonCode(), s.getCreatedAt(), s.getUpdatedAt());
    }
}
