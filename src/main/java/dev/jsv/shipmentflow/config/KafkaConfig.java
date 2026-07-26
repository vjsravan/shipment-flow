package dev.jsv.shipmentflow.config;

import dev.jsv.shipmentflow.messaging.ShipmentEvent;
import dev.jsv.shipmentflow.messaging.ShipmentEventConsumer;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
public class KafkaConfig {

    /**
     * Three partitions so ordering-per-key is actually exercised rather than
     * accidentally guaranteed by there being only one partition. A single-partition
     * topic hides every ordering bug you have.
     */
    @Bean
    public NewTopic shipmentEvents() {
        return TopicBuilder.name(ShipmentEventConsumer.TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic shipmentEventsDlt() {
        return TopicBuilder.name(ShipmentEventConsumer.DLT)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public KafkaTemplate<String, ShipmentEvent> kafkaTemplate(ProducerFactory<String, ShipmentEvent> factory) {
        KafkaTemplate<String, ShipmentEvent> template = new KafkaTemplate<>(factory);
        template.setObservationEnabled(true);   // propagates trace context into headers
        return template;
    }

    // Deliberately NO JsonMessageConverter bean here.
    //
    // Deserialization happens exactly once, in the consumer's JsonDeserializer (behind
    // ErrorHandlingDeserializer, configured in application.yml). Registering a
    // JsonMessageConverter as well makes the listener adapter try to convert a value
    // that is already a ShipmentEvent, and it only accepts String/Bytes/byte[] —
    // producing "IllegalStateException: Only String, Bytes, or byte[] supported" on
    // every single record.
    //
    // Pick one layer: deserializer OR converter. This project uses the deserializer,
    // because ErrorHandlingDeserializer is what keeps an unparseable record from
    // poisoning the partition forever.
}
