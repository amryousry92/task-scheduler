# Runtime image only: the jar is built on the host first (make package), so the image build does
# not need its own Maven setup or network access to Maven repositories.
FROM eclipse-temurin:25-jre

RUN groupadd --system app && useradd --system --gid app --home-dir /app app
WORKDIR /app
COPY target/task-scheduler-*.jar /app/app.jar
USER app

EXPOSE 8080
# Exec form: java is PID 1 and receives SIGTERM directly, so graceful shutdown (ADR-003) runs.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
