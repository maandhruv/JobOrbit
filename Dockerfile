# ══════════════════════════════════════════════════════════
#  Distributed Job Scheduler — Multi-stage Docker Build
# ══════════════════════════════════════════════════════════
#  Stage 1: Build fat JAR with Gradle
#  Stage 2: Slim JRE runtime image
# ══════════════════════════════════════════════════════════

# ── Stage 1: Build ──────────────────────────────────────
FROM eclipse-temurin:17-jdk AS builder

WORKDIR /app

# Cache Gradle wrapper + dependencies before copying source
COPY gradle/           gradle/
COPY gradlew           gradlew
COPY build.gradle      build.gradle
COPY settings.gradle   settings.gradle
RUN chmod +x gradlew && ./gradlew --no-daemon dependencies 2>/dev/null || true

# Copy source + resources
COPY src/              src/
COPY sql/              sql/

# Build fat JAR (skip tests — they need Postgres/ZK)
RUN ./gradlew --no-daemon fatJar -x test \
    && ls -la build/libs/

# ── Stage 2: Runtime ────────────────────────────────────
FROM eclipse-temurin:17-jre AS runtime

LABEL maintainer="dhruvmaan"
LABEL description="Distributed Job Scheduler with built-in dashboard"

RUN groupadd -r app && useradd -r -g app app
WORKDIR /app

# Copy the fat JAR from builder
COPY --from=builder /app/build/libs/*-all.jar app.jar

# Copy schema for reference (docker-entrypoint-initdb uses a volume mount)
COPY --from=builder /app/sql/ sql/

USER app

# The scheduler listens on 8080, workers on their configured port
EXPOSE 8080

# Health check — hits the scheduler's /health endpoint
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
    CMD curl -sf http://localhost:8080/health || exit 1

# Default: run as scheduler (override MODE env to run as worker)
ENV MODE=scheduler
ENTRYPOINT ["java", "-jar", "app.jar"]
