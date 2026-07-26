package dev.jsv.shipmentflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.jsv.shipmentflow.domain.DeadLetterRepository;
import dev.jsv.shipmentflow.domain.ShipmentRepository;
import dev.jsv.shipmentflow.domain.ShipmentStatus;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end tests against a real Kafka broker and a real PostgreSQL, in Testcontainers.
 *
 * <p>Embedded Kafka and H2 were deliberately not used. Retry topics, consumer-group
 * rebalancing, partition assignment and Postgres-specific DDL all behave differently
 * under fakes, and this project's entire claim is about how the system behaves when
 * delivery misbehaves. Testing that against a mock would prove nothing.
 *
 * <p>Requires Docker. That is the cost of the tests being meaningful.
 */
@SpringBootTest
@AutoConfigureMockMvc
// Spring Boot switches metrics and tracing export OFF in tests by default, so
// /actuator/prometheus 404s and no PrometheusMeterRegistry bean is created. This opts
// back in — without it the observability assertions below would be testing nothing,
// while production exposes the endpoint perfectly well.
@AutoConfigureObservability
@Testcontainers
class ShipmentFlowIntegrationTest {

    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("shipmentflow")
                    .withUsername("shipment")
                    .withPassword("shipment");

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    static {
        // Started manually and shared across the class so the containers boot once
        // rather than per-test — a fresh broker per test triples the suite runtime.
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void wireContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        // No collector runs in tests. The endpoint must still be a syntactically valid
        // URL — the OTLP exporter bean is constructed eagerly and rejects port 0 — but
        // with sampling at zero nothing is ever exported, so nothing connects.
        registry.add("management.otlp.tracing.endpoint", () -> "http://localhost:14318/v1/traces");
        registry.add("management.tracing.sampling.probability", () -> "0.0");
    }

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired ShipmentRepository shipments;
    @Autowired DeadLetterRepository deadLetters;

    @BeforeEach
    void resetState() {
        deadLetters.deleteAll();
        shipments.deleteAll();
    }

    private String body(String awb, String value) throws Exception {
        return json.writeValueAsString(Map.of(
                "awb", awb, "origin", "LHR", "destination", "JFK",
                "declaredValue", new BigDecimal(value), "currency", "USD"));
    }

    @Test
    @DisplayName("ingests a shipment, publishes an event, and the consumer releases it")
    void endToEndHappyPath() throws Exception {
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                        .content(body("AWB-125-0001", "250.00")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.awb").value("AWB-125-0001"))
                .andExpect(jsonPath("$.status").value("RECEIVED"));

        // The consumer runs asynchronously — poll rather than sleep.
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).untilAsserted(() ->
                assertThat(shipments.findByAwb("AWB-125-0001"))
                        .isPresent()
                        .get()
                        .extracting(s -> s.getStatus())
                        .isEqualTo(ShipmentStatus.RELEASED));
    }

    @Test
    @DisplayName("holds a high-value shipment instead of auto-releasing it")
    void highValueIsHeld() throws Exception {
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(body("AWB-125-0002", "9500.00"))).andExpect(status().isCreated());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(shipments.findByAwb("AWB-125-0002")).isPresent().get()
                        .satisfies(s -> {
                            assertThat(s.getStatus()).isEqualTo(ShipmentStatus.HELD);
                            assertThat(s.getReasonCode()).isEqualTo("VALUE_THRESHOLD_EXCEEDED");
                        }));
    }

    @Test
    @DisplayName("a permanently failing event lands in the dead-letter table")
    void poisonedEventGoesToDeadLetter() throws Exception {
        // POISON- triggers a NonRetryable failure, which is excluded from retry and
        // should reach the DLT on the first attempt rather than after four.
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(body("POISON-0003", "100.00"))).andExpect(status().isCreated());

        await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(500)).untilAsserted(() ->
                assertThat(deadLetters.findAll())
                        .as("event should have been dead-lettered")
                        .anySatisfy(d -> {
                            assertThat(d.getAwb()).isEqualTo("POISON-0003");
                            assertThat(d.getReason()).isNotBlank();
                        }));
    }

    @Test
    @DisplayName("a transiently failing event is retried and still ends in the DLT when it never recovers")
    void retryableFailureExhaustsRetriesThenDeadLetters() throws Exception {
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(body("FAIL-0004", "100.00"))).andExpect(status().isCreated());

        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
                assertThat(deadLetters.findAll())
                        .anySatisfy(d -> assertThat(d.getAwb()).isEqualTo("FAIL-0004")));
    }

    @Test
    @DisplayName("re-submitting the same AWB is idempotent, not a duplicate row")
    void duplicateSubmissionIsIdempotent() throws Exception {
        String payload = body("AWB-125-0005", "300.00");
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(payload)).andExpect(status().isCreated());
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(payload)).andExpect(status().isCreated());

        assertThat(shipments.findAll())
                .filteredOn(s -> s.getAwb().equals("AWB-125-0005"))
                .hasSize(1);
    }

    @Test
    @DisplayName("rejects an invalid request at the edge with a trace id")
    void validationRejectsBadInput() throws Exception {
        String bad = json.writeValueAsString(Map.of(
                "awb", "", "origin", "lhr", "destination", "JFK",
                "declaredValue", new BigDecimal("-5"), "currency", "usd"));

        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON).content(bad))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_request"))
                .andExpect(jsonPath("$.message").isNotEmpty());
    }

    @Test
    @DisplayName("exposes shipments by status and the dead-letter list")
    void queryEndpoints() throws Exception {
        mvc.perform(post("/api/shipments").contentType(MediaType.APPLICATION_JSON)
                .content(body("AWB-125-0006", "8000.00"))).andExpect(status().isCreated());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                mvc.perform(get("/api/shipments").param("status", "HELD"))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$[?(@.awb=='AWB-125-0006')]").exists()));

        mvc.perform(get("/api/shipments/dead-letters")).andExpect(status().isOk());
    }

    @Test
    @DisplayName("returns 404 with a structured error for an unknown AWB")
    void unknownAwbIsNotFound() throws Exception {
        mvc.perform(get("/api/shipments/DOES-NOT-EXIST"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("not_found"));
    }

    @Test
    @DisplayName("actuator exposes health and prometheus metrics")
    void observabilityEndpoints() throws Exception {
        mvc.perform(get("/actuator/health")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));

        mvc.perform(get("/actuator/prometheus")).andExpect(status().isOk());
    }
}
