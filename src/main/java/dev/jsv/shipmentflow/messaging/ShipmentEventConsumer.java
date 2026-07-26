package dev.jsv.shipmentflow.messaging;

import dev.jsv.shipmentflow.domain.ShipmentStatus;
import dev.jsv.shipmentflow.service.ProcessingException;
import dev.jsv.shipmentflow.service.ShipmentService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Consumes shipment events, with retry and dead-letter handling.
 *
 * <h2>Retry topology</h2>
 * {@link RetryableTopic} provisions separate retry topics rather than blocking the
 * consumer thread. This matters: an in-memory {@code Thread.sleep} retry holds the
 * partition, so one poisoned message stalls every well-behaved message queued behind it
 * — head-of-line blocking that turns a single bad record into a stalled partition.
 * Non-blocking retry moves the failing record aside and keeps the main topic flowing.
 *
 * <h2>What is retried, and what is not</h2>
 * Only {@link ProcessingException} with {@code retryable=true} goes round again. A
 * malformed payload will fail identically on every attempt, so retrying it wastes four
 * round trips and delays the dead-letter record an operator actually needs to see.
 * Those are excluded and land in the DLT immediately.
 *
 * <h2>Idempotency</h2>
 * Delivery is at-least-once, so this method must tolerate seeing the same event twice.
 * {@link ShipmentService#processEvent} de-duplicates on {@code eventId} against a
 * durable table — not an in-memory cache, which would be empty after a pod restart and
 * therefore useless in exactly the situation redelivery happens.
 */
@Component
public class ShipmentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(ShipmentEventConsumer.class);

    public static final String TOPIC = "shipment.events";
    public static final String DLT = "shipment.events-dlt";

    private final ShipmentService shipments;
    private final Counter processed;
    private final Counter retried;
    private final Counter deadLettered;

    public ShipmentEventConsumer(ShipmentService shipments, MeterRegistry registry) {
        this.shipments = shipments;
        this.processed = Counter.builder("shipment.events.processed")
                .description("Events processed successfully").register(registry);
        this.retried = Counter.builder("shipment.events.retried")
                .description("Deliveries that failed and were sent to a retry topic").register(registry);
        this.deadLettered = Counter.builder("shipment.events.dead_lettered")
                .description("Events exhausted retries and landed in the DLT").register(registry);
    }

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 500, multiplier = 2.0, maxDelay = 8000),
            sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,
            dltTopicSuffix = "-dlt",
            // FAIL_ON_ERROR, not the ALWAYS_RETRY_ON_ERROR default. If the DLT handler
            // itself throws, the default republishes the record to the DLT — which is
            // the same topic that just failed, so it fails again, forever. That is an
            // unbounded write loop that fills the broker's disk and buries the original
            // failure under thousands of copies of itself. Failing loudly here means one
            // stack trace instead of an incident.
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            // A permanent failure must not consume the retry budget.
            exclude = { IllegalArgumentException.class, ProcessingException.NonRetryable.class }
    )
    @KafkaListener(topics = TOPIC, groupId = "shipment-processor")
    public void onEvent(ShipmentEvent event,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {

        MDC.put("eventId", String.valueOf(event.eventId()));
        MDC.put("awb", event.awb());
        try {
            int tries = attempt == null ? 1 : attempt;
            if (tries > 1) {
                retried.increment();
                log.warn("retry {} for event {} on {}", tries, event.eventId(), event.awb());
            }

            ShipmentStatus outcome = shipments.processEvent(event);
            processed.increment();
            log.info("processed event {} awb={} partition={} -> {}",
                    event.eventId(), event.awb(), partition, outcome);
        } finally {
            MDC.clear();
        }
    }

    /**
     * Terminal handler for events that exhausted retries.
     *
     * <p>This does not swallow the failure. It records the event as unprocessable and
     * increments a counter that a Grafana alert watches — a DLT that nobody is paged on
     * is just a slower way to lose data.
     */
    @DltHandler
    public void onDeadLetter(ShipmentEvent event,
                             // Not required: a record replayed or published straight to
                             // the DLT carries no ORIGINAL_TOPIC header, and a missing
                             // header must not throw — throwing in here is what starts
                             // the republish loop this handler exists to end.
                             @Header(name = KafkaHeaders.ORIGINAL_TOPIC, required = false) String originalTopic,
                             @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String reason) {
        deadLettered.increment();
        MDC.put("eventId", String.valueOf(event.eventId()));
        MDC.put("awb", event.awb());
        try {
            log.error("DEAD LETTER event={} awb={} from={} reason={}",
                    event.eventId(), event.awb(),
                    originalTopic == null ? "(unknown)" : originalTopic, reason);
            shipments.recordDeadLetter(event, reason);
        } finally {
            MDC.clear();
        }
    }

    /** Raw-record variant used by the integration tests to assert on DLT contents. */
    public static String describe(ConsumerRecord<String, ?> record) {
        return "%s[%d]@%d key=%s".formatted(
                record.topic(), record.partition(), record.offset(), record.key());
    }
}
