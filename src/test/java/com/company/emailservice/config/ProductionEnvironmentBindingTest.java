package com.company.emailservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * The environment variable names operators set on ECS.
 *
 * <p>Spring Boot maps a property to an environment variable by upper-casing it,
 * turning dots into underscores, and removing dashes. This test puts those names
 * into a {@link SystemEnvironmentPropertySource}, which is the same source the
 * process environment uses at startup, and reads the properties back.
 */
class ProductionEnvironmentBindingTest {

    /**
     * Scenario: each production setting is present only as an environment variable,
     * in the dashes-removed form.
     * Expected: the property reads back the value. A wrong name would be null.
     */
    @Test
    void uniformEnvironmentNamesBind() {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("spring.kafka.bootstrap-servers", "SPRING_KAFKA_BOOTSTRAPSERVERS");
        expected.put("email-service.kafka.auth", "EMAILSERVICE_KAFKA_AUTH");
        expected.put("spring.kafka.listener.shutdown-timeout", "SPRING_KAFKA_LISTENER_SHUTDOWNTIMEOUT");
        expected.put("spring.datasource.url", "SPRING_DATASOURCE_URL");
        expected.put("spring.datasource.username", "SPRING_DATASOURCE_USERNAME");
        expected.put("spring.datasource.password", "SPRING_DATASOURCE_PASSWORD");
        expected.put("email-service.smtp.host", "EMAILSERVICE_SMTP_HOST");
        expected.put("email-service.smtp.port", "EMAILSERVICE_SMTP_PORT");
        expected.put("email-service.smtp.transport", "EMAILSERVICE_SMTP_TRANSPORT");
        expected.put("email-service.smtp.username", "EMAILSERVICE_SMTP_USERNAME");
        expected.put("email-service.smtp.password", "EMAILSERVICE_SMTP_PASSWORD");
        expected.put("email-service.smtp.from-address", "EMAILSERVICE_SMTP_FROMADDRESS");
        expected.put("email-service.smtp.message-id-domain", "EMAILSERVICE_SMTP_MESSAGEIDDOMAIN");
        expected.put("email-service.capacity.instances", "EMAILSERVICE_CAPACITY_INSTANCES");
        expected.put("email-service.topics.normal", "EMAILSERVICE_TOPICS_NORMAL");
        expected.put("email-service.topics.high", "EMAILSERVICE_TOPICS_HIGH");
        expected.put("email-service.topics.retry-30s", "EMAILSERVICE_TOPICS_RETRY30S");
        expected.put("email-service.topics.retry-5m", "EMAILSERVICE_TOPICS_RETRY5M");
        expected.put("email-service.topics.retry-1h", "EMAILSERVICE_TOPICS_RETRY1H");
        expected.put("email-service.topics.dlt", "EMAILSERVICE_TOPICS_DLT");
        expected.put("email-service.consumer-group-prefix", "EMAILSERVICE_CONSUMERGROUPPREFIX");
        expected.put("email-service.protection.listener-concurrency", "EMAILSERVICE_PROTECTION_LISTENERCONCURRENCY");
        expected.put("email-service.protection.high-listener-concurrency", "EMAILSERVICE_PROTECTION_HIGHLISTENERCONCURRENCY");
        expected.put("email-service.attachments.bucket", "EMAILSERVICE_ATTACHMENTS_BUCKET");
        expected.put("email-service.attachments.region", "EMAILSERVICE_ATTACHMENTS_REGION");
        expected.put("email-service.observability.alert-topic-arn", "EMAILSERVICE_OBSERVABILITY_ALERTTOPICARN");
        expected.put("email-service.observability.alert-region", "EMAILSERVICE_OBSERVABILITY_ALERTREGION");
        expected.put("email-service.observability.metrics-port", "EMAILSERVICE_OBSERVABILITY_METRICSPORT");
        expected.put("email-service.security.mode", "EMAILSERVICE_SECURITY_MODE");
        expected.put("email-service.security.gateway-secret", "EMAILSERVICE_SECURITY_GATEWAYSECRET");
        expected.put("email-service.security.iam-callers", "EMAILSERVICE_SECURITY_IAMCALLERS");
        expected.put("email-service.security.audience", "EMAILSERVICE_SECURITY_AUDIENCE");
        expected.put("email-service.security.service-name-claim", "EMAILSERVICE_SECURITY_SERVICENAMECLAIM");
        expected.put("email-service.retention.period", "EMAILSERVICE_RETENTION_PERIOD");
        expected.put("spring.security.oauth2.resourceserver.jwt.issuer-uri", "SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUERURI");
        expected.put("management.cloudwatch.metrics.export.enabled", "MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_ENABLED");
        expected.put("management.cloudwatch.metrics.export.namespace", "MANAGEMENT_CLOUDWATCH_METRICS_EXPORT_NAMESPACE");
        expected.put("management.otlp.tracing.endpoint", "MANAGEMENT_OTLP_TRACING_ENDPOINT");
        expected.put("management.tracing.sampling.probability", "MANAGEMENT_TRACING_SAMPLING_PROBABILITY");
        expected.put("server.shutdown", "SERVER_SHUTDOWN");
        expected.put("spring.lifecycle.timeout-per-shutdown-phase", "SPRING_LIFECYCLE_TIMEOUTPERSHUTDOWNPHASE");

        Map<String, Object> env = new LinkedHashMap<>();
        expected.forEach((property, variable) -> env.put(variable, "value-for-" + property));
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(
                        StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, env));

        Binder binder = Binder.get(environment);
        expected.forEach((property, variable) -> assertThat(binder.bind(property, Bindable.of(String.class)).orElse(null))
                .as(variable + " -> " + property)
                .isEqualTo("value-for-" + property));
    }

    /**
     * Scenario: SCRAM is configured only with environment variables.
     * Expected: the Kafka property map receives the protocol, mechanism and JAAS line.
     */
    @Test
    void scramClientPropertiesBindFromEnvironmentVariables() {
        Map<String, Object> env = Map.of(
                "SPRING_KAFKA_PROPERTIES_SECURITY_PROTOCOL", "SASL_SSL",
                "SPRING_KAFKA_PROPERTIES_SASL_MECHANISM", "SCRAM-SHA-512",
                "SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG", "jaas-line");
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(
                        StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, env));
        Map<String, String> properties = Binder.get(environment)
                .bind("spring.kafka.properties", Bindable.mapOf(String.class, String.class))
                .orElse(Map.of());
        assertThat(properties)
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsEntry("sasl.jaas.config", "jaas-line");
    }
}
