# shipment-flow

Event-driven customs shipment processing — REST ingest, Kafka pipeline, non-blocking
retry with dead-letter handling, and end-to-end observability. Java 21, Spring Boot 3,
PostgreSQL, OpenTelemetry, Grafana.

The whole stack runs with one command and is tested against a **real Kafka broker and a
real PostgreSQL**, not embedded fakes.

```bash
docker compose up --build     # full stack: app, Kafka, Postgres, OTel, Tempo, Prometheus, Grafana
./load-test.sh                # drives representative traffic through it
```

Then: **[Grafana](http://localhost:3000/d/shipment-flow)** · **[Prometheus](http://localhost:9090)** · `localhost:8080/actuator`

---

## Architecture

```mermaid
flowchart LR
    Client([Client]) -->|POST /api/shipments| API[REST API<br/>Spring Boot]

    API -->|1 commit| PG[(PostgreSQL<br/>shipments · processed_events · dead_letters)]
    API -->|2 publish<br/>keyed by AWB| T[shipment.events<br/>3 partitions]

    T --> C[Consumer<br/>shipment-processor]
    C -->|success| PG
    C -->|retryable failure| R1[retry topic<br/>500ms → 1s → 2s]
    R1 --> C
    C -->|exhausted / permanent| DLT[shipment.events-dlt]
    DLT --> DLH[DLT handler] --> PG

    API -.->|traces| OC[OTel Collector] --> TP[(Tempo)]
    C -.->|traces| OC
    API -.->|/actuator/prometheus| PR[(Prometheus)]
    TP --> G[Grafana]
    PR --> G

    classDef store fill:#1e3a5f,stroke:#4a90d9,color:#fff
    classDef broker fill:#3d2c1e,stroke:#d97706,color:#fff
    classDef obs fill:#1e3d2f,stroke:#059669,color:#fff
    class PG,TP,PR store
    class T,R1,DLT broker
    class OC,G obs
```

**Write ordering is deliberate.** The database commits *before* the event is published.
Postgres and Kafka are separate systems and no transaction spans them, so one of the two
failure modes has to be chosen: a committed shipment with no event (detectable and
repairable by a reconciliation sweep), or an event for a shipment that does not exist
(consumers fail forever on a row that is never coming). The first is recoverable, so
that is the one this takes. The rigorous fix is a transactional outbox — noted in the
code so the trade-off reads as a decision rather than an oversight.

---

## The parts worth reading

### Non-blocking retry

`@RetryableTopic` provisions **separate retry topics** instead of sleeping on the
consumer thread. This is the difference between a bad record delaying itself and a bad
record delaying everything:

> An in-memory `Thread.sleep` retry holds the partition. One poisoned message then
> stalls every healthy message queued behind it — head-of-line blocking that turns a
> single bad record into a stalled partition.

Backoff is 500ms → 1s → 2s across four attempts, then the dead-letter topic.

### Not everything is retried

```java
exclude = { IllegalArgumentException.class, ProcessingException.NonRetryable.class }
```

A downstream timeout deserves another attempt. A malformed declaration will fail
identically on every attempt — retrying it burns four round trips and delays the
dead-letter record an operator actually needs. The retryable/non-retryable split is the
single most consequential decision in a consumer, and collapsing it is the most common
way this goes wrong.

### Idempotency that survives a restart

Kafka is at-least-once, so the consumer must tolerate seeing an event twice. The
deduplication ledger is a **Postgres table**, written in the same transaction as the
state change it guards.

An in-memory dedupe set would pass every test and fail in production, because
redelivery happens after a crash or a consumer-group rebalance — precisely when the
in-process cache is empty.

### Ordering per shipment

Events are keyed by AWB. Kafka orders within a partition and never across them, so
keying by AWB is what guarantees a status update cannot overtake the creation event it
depends on. The topic has **three partitions** specifically so this is exercised — a
single-partition topic hides every ordering bug you have.

### Dead letters are queryable, not just queued

```
GET /api/shipments/dead-letters
```

Failed events land in a database table behind the same REST API as everything else. A
DLT topic on its own is a queue nobody looks at; the point is that an operator can work
through the list.

---

## Observability

| signal | how |
|---|---|
| **Traces** | Micrometer Tracing → OTLP → Collector → Tempo. Context propagates through Kafka headers, so one trace spans HTTP → producer → consumer → database. |
| **Metrics** | Micrometer → Prometheus. Custom counters for published / processed / retried / dead-lettered, plus a timer with p50/p95/p99. |
| **Logs** | `traceId` and `spanId` in every line via MDC, alongside the `awb`. That is what makes logs joinable to traces. |
| **Correlation** | Every API error response carries its `traceId` — the cheapest observability win available and the one most often skipped. |

The Grafana dashboard is provisioned automatically. **Consumer lag** is the panel that
matters most: rising lag means the consumer is falling behind production and will keep
falling behind until something changes.

Latency is shown as percentiles rather than a mean. A p50 of 40ms next to a p99 of 3s is
a completely different system from a flat 200ms, and the mean hides exactly that.

---

## API

```bash
curl -X POST localhost:8080/api/shipments \
  -H 'Content-Type: application/json' \
  -d '{"awb":"AWB-125-44821903","origin":"LHR","destination":"JFK",
       "declaredValue":250.00,"currency":"USD"}'
```

| endpoint | purpose |
|---|---|
| `POST /api/shipments` | ingest — idempotent on AWB |
| `GET /api/shipments/{awb}` | one shipment |
| `GET /api/shipments?status=HELD` | filter by status |
| `GET /api/shipments/dead-letters` | events that exhausted retries |
| `GET /actuator/health` | liveness and readiness probes |
| `GET /actuator/prometheus` | metrics scrape |

Shipments above **1,000** declared value are `HELD` rather than auto-released. Two AWB
prefixes seed failures so the retry and dead-letter paths can be exercised
deterministically: `FAIL-` raises a retryable error, `POISON-` a permanent one.

---

## Tests

Two tiers, so a broken business rule fails in seconds rather than after waiting for
containers to boot.

| tier | needs | covers |
|---|---|---|
| `ShipmentDomainTest` | nothing | 11 tests — lifecycle, terminal states, partition keying, failure classification |
| `ShipmentFlowIntegrationTest` | Docker | 9 tests — full path against real Kafka + Postgres, including retry → DLT, idempotent resubmission, validation |

```bash
mvn test -Dtest=ShipmentDomainTest    # fast tier, no Docker
mvn verify                            # everything, needs Docker
```

<details>
<summary><b>Running the integration tier without Docker Desktop</b></summary>

Docker Desktop dropped macOS 13 support at v4.48.0. [Colima](https://github.com/abiosoft/colima)
is a drop-in replacement with no macOS version ceiling:

```bash
# binaries only, no Homebrew and no sudo
curl -sL -o ~/.local/bin/colima \
  https://github.com/abiosoft/colima/releases/latest/download/colima-Darwin-x86_64
chmod +x ~/.local/bin/colima
# plus limactl and the docker CLI on PATH

colima start --cpu 4 --memory 8 --disk 60
```

Testcontainers cannot autodetect Colima's socket, so point it there:

```bash
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
# Ryuk mounts the daemon socket from *inside* the VM, where it lives at the default path
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

The Docker API version is already pinned in `pom.xml` — `docker-java` negotiates 1.32 by
default and Docker Engine 25+ rejects anything below 1.40.

</details>

**Embedded Kafka and H2 were deliberately avoided.** Retry topics, consumer-group
rebalancing and Postgres DDL all behave differently under fakes, and this project's
entire claim is about how the system behaves when delivery misbehaves. Testing that
against a mock would prove nothing.

---

## Deployment

`.github/workflows/ci.yml` runs unit → integration → image build, publishing to GHCR on
`main`.

**Azure Container Apps** deployment is wired but gated behind `vars.AZURE_ENABLED` so
the pipeline stays green without a subscription. To enable it:

1. Create a service principal and store the JSON as the `AZURE_CREDENTIALS` secret.
2. Set repository variables `AZURE_ENABLED=true`, `AZURE_RESOURCE_GROUP`,
   `AZURE_CONTAINERAPP_ENV`.
3. Create the container-app secrets (`db-url`, `db-user`, `db-password`,
   `kafka-bootstrap`, `otlp-endpoint`) in the target environment.

Managed Kafka and Postgres are assumed in that setup — Event Hubs' Kafka surface and
Azure Database for PostgreSQL both work unchanged, since neither the producer nor the
consumer depends on anything broker-specific.

The container runs as a **non-root user** and sets `MaxRAMPercentage`, because a JVM
without it sizes its heap against the host's memory rather than the cgroup limit and
gets OOM-killed under a container cap.

---

## Honest scope

This is a portfolio project built to demonstrate patterns, not a product. Specifically:

- **Single-node Kafka and Postgres.** No replication, no failover, no partition
  rebalancing under real load.
- **The outbox pattern is described, not implemented.** The commit-then-publish ordering
  narrows the window; it does not close it.
- **Screening logic is a value threshold**, standing in for what would really be a rules
  engine and several regulatory integrations.
- **No authentication.** Spring Security is deliberately absent so the messaging and
  observability paths stay legible; a real deployment needs OAuth 2.0 in front of it.

---

## License

MIT
