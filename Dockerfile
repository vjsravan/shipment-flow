# ── build ──
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
# Copy the POM alone first so the dependency layer is cached and only re-resolves
# when dependencies actually change, not on every source edit.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q clean package -DskipTests

# ── runtime ──
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Non-root: a container that runs as root gives an RCE the whole host.
RUN addgroup -S app && adduser -S app -G app
COPY --from=build /build/target/shipment-flow-*.jar app.jar
USER app

EXPOSE 8080

# Container-aware heap sizing. Without MaxRAMPercentage the JVM sizes against the host's
# memory, not the container limit, and gets OOM-killed under a cgroup cap.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseG1GC -XX:+ExitOnOutOfMemoryError"

HEALTHCHECK --interval=15s --timeout=3s --start-period=45s --retries=3 \
  CMD wget -q --spider http://localhost:8080/actuator/health/readiness || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
