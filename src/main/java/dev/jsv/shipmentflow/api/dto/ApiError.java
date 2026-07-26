package dev.jsv.shipmentflow.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(String error, String message, String traceId, Instant timestamp) {
    public static ApiError of(String error, String message, String traceId) {
        return new ApiError(error, message, traceId, Instant.now());
    }
}
