package dev.jsv.shipmentflow.api;

import dev.jsv.shipmentflow.api.dto.ApiError;
import dev.jsv.shipmentflow.api.dto.CreateShipmentRequest;
import dev.jsv.shipmentflow.api.dto.DeadLetterResponse;
import dev.jsv.shipmentflow.api.dto.ShipmentResponse;
import dev.jsv.shipmentflow.domain.Shipment;
import dev.jsv.shipmentflow.domain.ShipmentStatus;
import dev.jsv.shipmentflow.service.ShipmentService;
import io.micrometer.tracing.Tracer;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST surface.
 *
 * <p>Every error response carries the current {@code traceId}. That single field is what
 * turns a support ticket from "it failed around 2pm" into a trace you can open directly
 * in Grafana — the cheapest observability win available, and the one most often skipped.
 */
@RestController
@RequestMapping("/api/shipments")
public class ShipmentController {

    private final ShipmentService shipments;
    private final Tracer tracer;

    public ShipmentController(ShipmentService shipments, Tracer tracer) {
        this.shipments = shipments;
        this.tracer = tracer;
    }

    @PostMapping
    public ResponseEntity<ShipmentResponse> create(@Valid @RequestBody CreateShipmentRequest request) {
        Shipment shipment = shipments.ingest(
                request.awb(), request.origin(), request.destination(),
                request.declaredValue(), request.currency());

        return ResponseEntity
                .created(URI.create("/api/shipments/" + shipment.getId()))
                .body(ShipmentResponse.from(shipment));
    }

    @GetMapping("/{awb}")
    public ResponseEntity<?> byAwb(@PathVariable String awb) {
        // Explicit type witness: the two branches produce different body types, and
        // without it inference unifies on the first one and fails to compile.
        return shipments.findByAwb(awb)
                .<ResponseEntity<?>>map(s -> ResponseEntity.ok(ShipmentResponse.from(s)))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(ApiError.of("not_found", "no shipment with awb " + awb, currentTraceId())));
    }

    @GetMapping
    public List<ShipmentResponse> list(@RequestParam(required = false) ShipmentStatus status) {
        List<Shipment> found = status == null ? shipments.findAll() : shipments.findByStatus(status);
        return found.stream().map(ShipmentResponse::from).collect(Collectors.toList());
    }

    /** Operator view of everything that exhausted its retries. */
    @GetMapping("/dead-letters")
    public List<DeadLetterResponse> deadLetters() {
        return shipments.deadLetters().stream()
                .map(DeadLetterResponse::from)
                .collect(Collectors.toList());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> onValidationFailure(MethodArgumentNotValidException ex) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(e -> e.getField() + ": " + e.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ResponseEntity.badRequest()
                .body(ApiError.of("invalid_request", detail, currentTraceId()));
    }

    private String currentTraceId() {
        var span = tracer.currentSpan();
        return span == null ? null : span.context().traceId();
    }
}
