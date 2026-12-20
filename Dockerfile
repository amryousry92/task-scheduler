# syntax=docker/dockerfile:1
#
# Targets:
#   runtime  (default) builds the jar inside Docker, so `docker compose up --build` works from a clean clone.
#   prebuilt copies a jar built on the host (make up), for machines where Docker can't reach Maven Central.

FROM maven:3.10.2-eclipse-temurin-27 AS build
WORKDIR /build
COPY pom.xml checkstyle.xml ./
COPY src ./src
# Cache mount keeps downloaded dependencies between builds.
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -q -DskipTests package

FROM eclipse-temurin:25-jre AS base
RUN groupadd --system app && useradd --system --gid app --home-dir /app app
WORKDIR /app
EXPOSE 8080 8081
USER app
# Exec form: java is PID 1 and receives SIGTERM directly, so graceful shutdown (ADR-003) runs.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]

FROM base AS prebuilt
COPY target/task-scheduler-*.jar /app/app.jar

FROM base AS runtime
COPY --from=build /build/target/task-scheduler-*.jar /app/app.jar
