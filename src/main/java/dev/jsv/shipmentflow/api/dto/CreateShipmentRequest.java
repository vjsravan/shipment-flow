package dev.jsv.shipmentflow.api.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

/**
 * Inbound shipment.
 *
 * <p>Validated at the edge so a malformed request is rejected before it costs a database
 * round trip and a Kafka publish — and, more importantly, before it becomes an event that
 * some consumer has to dead-letter later.
 */
public record CreateShipmentRequest(
        @NotBlank(message = "awb is required")
        @Size(max = 32, message = "awb must be 32 characters or fewer")
        String awb,

        @NotBlank(message = "origin is required")
        @Pattern(regexp = "[A-Z]{3,4}", message = "origin must be a 3-4 letter airport code")
        String origin,

        @NotBlank(message = "destination is required")
        @Pattern(regexp = "[A-Z]{3,4}", message = "destination must be a 3-4 letter airport code")
        String destination,

        @NotNull(message = "declaredValue is required")
        @DecimalMin(value = "0.0", inclusive = false, message = "declaredValue must be positive")
        BigDecimal declaredValue,

        @NotBlank(message = "currency is required")
        @Pattern(regexp = "[A-Z]{3}", message = "currency must be a 3-letter ISO code")
        String currency
) {}
