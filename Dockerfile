# ---------------------------------------------------------------------------
# Build stage: compile and package (tests run in CI, not in the image build)
# ---------------------------------------------------------------------------
FROM maven:3.10.0-eclipse-temurin-27 AS build
WORKDIR /workspace

COPY pom.xml .
# Dependencies are resolved in their own layer, cached until pom.xml changes.
RUN mvn -B -ntp -q dependency:go-offline

COPY src ./src
RUN mvn -B -ntp -q package -DskipTests \
 && java -Djarmode=tools -jar target/accrua-*.jar extract --layers --launcher --destination target/extracted

# ---------------------------------------------------------------------------
# Runtime stage: JRE only, non-root, layered for fast rebuilds and pulls
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN addgroup -S accrua && adduser -S accrua -G accrua
USER accrua

# Least frequently changing layers first so code changes only rebuild the last layer.
COPY --from=build --chown=accrua:accrua /workspace/target/extracted/dependencies/ ./
COPY --from=build --chown=accrua:accrua /workspace/target/extracted/spring-boot-loader/ ./
COPY --from=build --chown=accrua:accrua /workspace/target/extracted/snapshot-dependencies/ ./
COPY --from=build --chown=accrua:accrua /workspace/target/extracted/application/ ./

ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError" \
    SPRING_PROFILES_ACTIVE=prod

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=3 \
  CMD wget -qO- http://localhost:8080/actuator/health/liveness || exit 1

ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
