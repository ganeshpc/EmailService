# Production image. Tests are not run here; ./mvnw verify does that.
FROM eclipse-temurin:21-jdk-jammy AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY src src
RUN chmod +x mvnw && ./mvnw -q -DskipTests package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
RUN useradd --system --uid 10001 --gid root appuser
COPY --from=build /src/target/email-service.jar /app/email-service.jar
USER appuser
# This slice has no HTTP port. The process is the Kafka consumer.
ENTRYPOINT ["java", "-jar", "/app/email-service.jar"]
