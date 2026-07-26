package dev.jsv.shipmentflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.jsv.shipmentflow.domain.DeadLetterRecord;
import dev.jsv.shipmentflow.domain.ProcessedEvent;
import dev.jsv.shipmentflow.domain.Shipment;
import dev.jsv.shipmentflow.domain.ShipmentStatus;
import dev.jsv.shipmentflow.messaging.ShipmentEvent;
import dev.jsv.shipmentflow.service.ProcessingException;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Fast unit tier — no Docker, no Spring context, runs anywhere in milliseconds.
 *
 * <p>The integration tier in {@link ShipmentFlowIntegrationTest} needs a real broker and
 * database and takes about a minute. Splitting them means the rules below stay
 * verifiable on a laptop without Docker, and CI still runs both.
 */
class ShipmentDomainTest {

    private static Shipment shipment(String awb, String value) {
        return new Shipment(awb, "LHR", "JFK", new BigDecimal(value), "USD");
    }

    @Nested
    @DisplayName("Shipment lifecycle")
    class Lifecycle {

        @Test
        @DisplayName("starts in RECEIVED with timestamps set")
        void startsReceived() {
            Shipment s = shipment("AWB-1", "100.00");
            assertThat(s.getStatus()).isEqualTo(ShipmentStatus.RECEIVED);
            assertThat(s.getId()).isNotNull();
            assertThat(s.getCreatedAt()).isNotNull().isEqualTo(s.getUpdatedAt());
        }

        @Test
        @DisplayName("transitions and stamps the reason code")
        void transitions() {
            Shipment s = shipment("AWB-2", "5000.00");
            s.transitionTo(ShipmentStatus.HELD, "VALUE_THRESHOLD_EXCEEDED");
            assertThat(s.getStatus()).isEqualTo(ShipmentStatus.HELD);
            assertThat(s.getReasonCode()).isEqualTo("VALUE_THRESHOLD_EXCEEDED");
        }

        @Test
        @DisplayName("refuses to move out of a terminal state")
        void terminalIsFinal() {
            // A late duplicate event must not resurrect a cleared shipment.
            Shipment s = shipment("AWB-3", "100.00");
            s.transitionTo(ShipmentStatus.RELEASED, "AUTO_CLEARED");

            assertThatThrownBy(() -> s.transitionTo(ShipmentStatus.HELD, "LATE_EVENT"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already RELEASED");
        }

        @Test
        @DisplayName("RELEASED and REJECTED are terminal, the rest are not")
        void terminalStates() {
            assertThat(ShipmentStatus.RELEASED.isTerminal()).isTrue();
            assertThat(ShipmentStatus.REJECTED.isTerminal()).isTrue();
            assertThat(ShipmentStatus.RECEIVED.isTerminal()).isFalse();
            assertThat(ShipmentStatus.HELD.isTerminal()).isFalse();
            assertThat(ShipmentStatus.SCREENING.isTerminal()).isFalse();
        }
    }

    @Nested
    @DisplayName("ShipmentEvent")
    class Events {

        @Test
        @DisplayName("partitions by AWB so per-shipment ordering is guaranteed")
        void partitionsByAwb() {
            // Round-robin keying would let a status update overtake the creation event.
            ShipmentEvent e = ShipmentEvent.received(UUID.randomUUID(), "AWB-125-99", "payload");
            assertThat(e.partitionKey()).isEqualTo("AWB-125-99");
        }

        @Test
        @DisplayName("always carries an event id for deduplication")
        void alwaysHasEventId() {
            ShipmentEvent generated = ShipmentEvent.received(UUID.randomUUID(), "AWB-1", "p");
            assertThat(generated.eventId()).isNotNull();

            ShipmentEvent deserialised =
                    new ShipmentEvent(null, UUID.randomUUID(), "AWB-1", "T", "p", null);
            assertThat(deserialised.eventId())
                    .as("a null id from a malformed producer must not break dedupe")
                    .isNotNull();
            assertThat(deserialised.occurredAt()).isNotNull();
        }

        @Test
        @DisplayName("distinct events get distinct ids")
        void idsAreUnique() {
            UUID shipmentId = UUID.randomUUID();
            assertThat(ShipmentEvent.received(shipmentId, "A", "p").eventId())
                    .isNotEqualTo(ShipmentEvent.received(shipmentId, "A", "p").eventId());
        }
    }

    @Nested
    @DisplayName("Failure classification")
    class Failures {

        @Test
        @DisplayName("NonRetryable is a ProcessingException so one catch covers both")
        void hierarchy() {
            assertThat(new ProcessingException.NonRetryable("bad payload"))
                    .isInstanceOf(ProcessingException.class);
        }

        @Test
        @DisplayName("a retryable failure is not a NonRetryable")
        void retryableIsDistinct() {
            // The consumer's exclude list depends on this distinction holding.
            assertThat(new ProcessingException("downstream timeout"))
                    .isNotInstanceOf(ProcessingException.NonRetryable.class);
        }
    }

    @Nested
    @DisplayName("Operational records")
    class Records {

        @Test
        @DisplayName("processed event records the id it guards")
        void processedEvent() {
            UUID eventId = UUID.randomUUID();
            UUID shipmentId = UUID.randomUUID();
            ProcessedEvent p = new ProcessedEvent(eventId, shipmentId);

            assertThat(p.getEventId()).isEqualTo(eventId);
            assertThat(p.getShipmentId()).isEqualTo(shipmentId);
            assertThat(p.getProcessedAt()).isNotNull();
        }

        @Test
        @DisplayName("dead letter keeps the payload and reason for replay")
        void deadLetterKeepsContext() {
            // Without the payload the record is a notification, not something an
            // operator can actually act on.
            DeadLetterRecord d = new DeadLetterRecord(
                    UUID.randomUUID(), "AWB-9", "SHIPMENT_RECEIVED",
                    "LHR->JFK 100 USD", "malformed declaration");

            assertThat(d.getPayload()).isEqualTo("LHR->JFK 100 USD");
            assertThat(d.getReason()).isEqualTo("malformed declaration");
            assertThat(d.getFailedAt()).isNotNull();
        }
    }

    @Nested
    @DisplayName("Kafka configuration guards")
    class ConfigGuards {

        /**
         * Regression guard for a real bug: registering a {@code MessageConverter} bean
         * alongside the consumer's {@code JsonDeserializer} makes the listener adapter
         * convert an already-deserialised value, failing every record with
         * "Only String, Bytes, or byte[] supported" — and, because the DLT handler fails
         * the same way, republishing to the DLT in an unbounded loop.
         *
         * <p>Deserialize in exactly one layer. This test fails if a converter bean is
         * ever added back.
         */
        @Test
        @DisplayName("KafkaConfig declares no MessageConverter bean")
        void noMessageConverterBean() {
            var offenders = java.util.Arrays.stream(
                            dev.jsv.shipmentflow.config.KafkaConfig.class.getDeclaredMethods())
                    .filter(m -> m.isAnnotationPresent(org.springframework.context.annotation.Bean.class))
                    .filter(m -> org.springframework.kafka.support.converter.MessageConverter.class
                            .isAssignableFrom(m.getReturnType()))
                    .map(java.lang.reflect.Method::getName)
                    .toList();

            assertThat(offenders)
                    .as("a MessageConverter bean double-converts values already handled "
                            + "by JsonDeserializer and breaks every record")
                    .isEmpty();
        }
    }
}
