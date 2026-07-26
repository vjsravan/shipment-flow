package dev.jsv.shipmentflow.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes shipment events.
 *
 * <p>Keyed by AWB so all events for one shipment land on the same partition and are
 * therefore ordered. Without a key Kafka round-robins, and a status update can overtake
 * the creation event it depends on — a bug that only appears under load and looks like
 * data corruption when it does.
 */
@Component
public class ShipmentEventProducer {

    private static final Logger log = LoggerFactory.getLogger(ShipmentEventProducer.class);

    private final KafkaTemplate<String, ShipmentEvent> kafka;
    private final Counter published;
    private final Counter failed;

    public ShipmentEventProducer(KafkaTemplate<String, ShipmentEvent> kafka, MeterRegistry registry) {
        this.kafka = kafka;
        this.published = Counter.builder("shipment.events.published")
                .description("Events published to Kafka").register(registry);
        this.failed = Counter.builder("shipment.events.publish_failed")
                .description("Publishes that never reached the broker").register(registry);
    }

    public void publish(ShipmentEvent event) {
        kafka.send(ShipmentEventConsumer.TOPIC, event.partitionKey(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        // Counted and logged rather than swallowed: a lost publish means a
                        // shipment exists with no event, which reconciliation must catch.
                        failed.increment();
                        log.error("failed to publish event {} for {}: {}",
                                event.eventId(), event.awb(), ex.getMessage());
                    } else {
                        published.increment();
                        log.debug("published event {} to {}[{}]@{}", event.eventId(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
