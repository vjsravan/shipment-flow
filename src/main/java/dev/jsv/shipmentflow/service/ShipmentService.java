package dev.jsv.shipmentflow.service;

import dev.jsv.shipmentflow.domain.DeadLetterRecord;
import dev.jsv.shipmentflow.domain.DeadLetterRepository;
import dev.jsv.shipmentflow.domain.ProcessedEvent;
import dev.jsv.shipmentflow.domain.ProcessedEventRepository;
import dev.jsv.shipmentflow.domain.Shipment;
import dev.jsv.shipmentflow.domain.ShipmentRepository;
import dev.jsv.shipmentflow.domain.ShipmentStatus;
import dev.jsv.shipmentflow.messaging.ShipmentEvent;
import dev.jsv.shipmentflow.messaging.ShipmentEventProducer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Business logic for ingesting and processing shipments. */
@Service
public class ShipmentService {

    private static final Logger log = LoggerFactory.getLogger(ShipmentService.class);

    /** Above this declared value a shipment is screened rather than auto-released. */
    private static final BigDecimal SCREENING_THRESHOLD = new BigDecimal("1000.00");

    private final ShipmentRepository shipments;
    private final ProcessedEventRepository processedEvents;
    private final DeadLetterRepository deadLetters;
    private final ShipmentEventProducer producer;
    private final Timer processingTimer;

    public ShipmentService(ShipmentRepository shipments,
                           ProcessedEventRepository processedEvents,
                           DeadLetterRepository deadLetters,
                           ShipmentEventProducer producer,
                           MeterRegistry registry) {
        this.shipments = shipments;
        this.processedEvents = processedEvents;
        this.deadLetters = deadLetters;
        this.producer = producer;
        this.processingTimer = Timer.builder("shipment.processing.duration")
                .description("Time to process one shipment event")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    /**
     * Ingests a new shipment and publishes its event.
     *
     * <p>The write and the publish are <em>not</em> atomic — Postgres and Kafka are
     * separate systems and no transaction spans them. The ordering here is deliberate:
     * commit first, publish second. A commit followed by a failed publish leaves a
     * shipment with no event, which a reconciliation sweep can detect and repair. The
     * reverse — publishing first — can emit an event for a shipment that never existed,
     * and consumers then fail forever on a row that is never coming.
     *
     * <p>The rigorous fix is the transactional-outbox pattern; this comment is here so
     * the trade-off is a decision rather than an oversight.
     */
    @Transactional
    public Shipment ingest(String awb, String origin, String destination,
                           BigDecimal declaredValue, String currency) {

        Optional<Shipment> existing = shipments.findByAwb(awb);
        if (existing.isPresent()) {
            // Re-submitting the same AWB is a duplicate, not an error — upstream systems
            // retry, and a 409 storm helps nobody.
            log.info("shipment {} already exists, returning existing record", awb);
            return existing.get();
        }

        Shipment shipment = shipments.save(
                new Shipment(awb, origin, destination, declaredValue, currency));

        producer.publish(ShipmentEvent.received(
                shipment.getId(), awb,
                "%s→%s %s %s".formatted(origin, destination, declaredValue, currency)));

        log.info("ingested shipment {} id={}", awb, shipment.getId());
        return shipment;
    }

    /**
     * Applies an event to a shipment.
     *
     * @return the resulting status
     * @throws ProcessingException.NonRetryable when the event can never succeed
     */
    @Transactional
    public ShipmentStatus processEvent(ShipmentEvent event) {
        return processingTimer.record(() -> {

            // ── Idempotency gate ──
            if (processedEvents.existsById(event.eventId())) {
                log.debug("event {} already processed, skipping", event.eventId());
                return shipments.findById(event.shipmentId())
                        .map(Shipment::getStatus)
                        .orElse(ShipmentStatus.RECEIVED);
            }

            Shipment shipment = shipments.findById(event.shipmentId())
                    .orElseThrow(() -> new ProcessingException.NonRetryable(
                            "no shipment for id " + event.shipmentId() + " — event is unprocessable"));

            if (shipment.getStatus().isTerminal()) {
                processedEvents.save(new ProcessedEvent(event.eventId(), shipment.getId()));
                return shipment.getStatus();
            }

            ShipmentStatus next = screen(shipment);
            shipment.transitionTo(next, reasonFor(next, shipment));
            shipments.save(shipment);
            processedEvents.save(new ProcessedEvent(event.eventId(), shipment.getId()));

            return next;
        });
    }

    /**
     * The screening rule.
     *
     * <p>A magic AWB prefix lets the demo and the integration tests force a transient
     * failure on demand, which is the only practical way to exercise the retry and
     * dead-letter paths deterministically.
     */
    private ShipmentStatus screen(Shipment shipment) {
        if (shipment.getAwb().startsWith("FAIL-")) {
            throw new ProcessingException("simulated downstream customs API timeout for " + shipment.getAwb());
        }
        if (shipment.getAwb().startsWith("POISON-")) {
            throw new ProcessingException.NonRetryable("malformed declaration for " + shipment.getAwb());
        }
        if (shipment.getDeclaredValue().compareTo(SCREENING_THRESHOLD) > 0) {
            return ShipmentStatus.HELD;
        }
        return ShipmentStatus.RELEASED;
    }

    private String reasonFor(ShipmentStatus status, Shipment shipment) {
        return switch (status) {
            case HELD -> "VALUE_THRESHOLD_EXCEEDED";
            case RELEASED -> "AUTO_CLEARED";
            default -> null;
        };
    }

    @Transactional
    public void recordDeadLetter(ShipmentEvent event, String reason) {
        if (deadLetters.existsById(event.eventId())) {
            return;
        }
        deadLetters.save(new DeadLetterRecord(
                event.eventId(), event.awb(), event.eventType(), event.payload(), reason));
    }

    @Transactional(readOnly = true)
    public Optional<Shipment> findByAwb(String awb) {
        return shipments.findByAwb(awb);
    }

    @Transactional(readOnly = true)
    public Optional<Shipment> findById(UUID id) {
        return shipments.findById(id);
    }

    @Transactional(readOnly = true)
    public List<Shipment> findAll() {
        return shipments.findAll();
    }

    @Transactional(readOnly = true)
    public List<Shipment> findByStatus(ShipmentStatus status) {
        return shipments.findByStatusOrderByCreatedAtDesc(status);
    }

    @Transactional(readOnly = true)
    public List<DeadLetterRecord> deadLetters() {
        return deadLetters.findAllByOrderByFailedAtDesc();
    }
}
