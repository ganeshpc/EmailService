# Production image. Tests are not run here; ./mvnw verify does that.
FROM eclipse-temurin:21-jdk-jammy AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY src src
RUN chmod +x mvnw && ./mvnw -q -DskipTests package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
# curl is the ECS health check. ca-certificates stays for SMTP TLS.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --gid root appuser
COPY --from=build /src/target/email-service.jar /app/email-service.jar
USER appuser
EXPOSE 8080 8081
# MaxRAMPercentage sizes the heap from the container limit. ExitOnOutOfMemoryError
# ends the process so ECS replaces it instead of continuing in a bad state.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/email-service.jar"]
