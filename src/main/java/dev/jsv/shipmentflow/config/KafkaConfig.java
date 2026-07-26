package dev.jsv.shipmentflow.config;

import dev.jsv.shipmentflow.messaging.ShipmentEvent;
import dev.jsv.shipmentflow.messaging.ShipmentEventConsumer;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.converter.JsonMessageConverter;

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

    @Bean
    public JsonMessageConverter jsonMessageConverter() {
        return new JsonMessageConverter();
    }
}
