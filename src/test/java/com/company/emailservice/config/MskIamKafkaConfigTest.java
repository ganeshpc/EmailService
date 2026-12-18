package com.company.emailservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

/**
 * MSK IAM auth is off until a profile or a property asks for it, and then every
 * Kafka client sees the same SASL settings. No broker is contacted.
 */
class MskIamKafkaConfigTest {

    /**
     * Scenario: the msk-iam profile is active.
     * Expected: consumer, producer and admin properties carry SASL_SSL, the IAM
     * mechanism, the JAAS module and the callback handler. The handler class is
     * on the classpath.
     */
    @Test
    void profileAddsIamPropertiesToEveryClient() throws Exception {
        Map<String, Object> clients = clientsFrom(environmentWithProfile());
        assertIam(clients);
        Class.forName(MskIamEnvironmentPostProcessor.CALLBACK);
    }

    /**
     * Scenario: {@code email-service.kafka.auth=msk-iam} and no profile.
     * Expected: the same client properties as the profile.
     */
    @Test
    void propertyAddsIamPropertiesToEveryClient() {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource(
                "test", Map.of("email-service.kafka.auth", "msk-iam")));
        assertIam(clientsFrom(environment));
    }

    /**
     * Scenario: nothing asks for IAM.
     * Expected: the SASL protocol is not set, so local Kafka stays plaintext.
     */
    @Test
    void defaultLeavesClientsOnPlaintext() {
        StandardEnvironment environment = new StandardEnvironment();
        new MskIamEnvironmentPostProcessor().postProcessEnvironment(environment, new SpringApplication());
        KafkaProperties kafka = bind(environment);
        assertThat(kafka.getProperties()).doesNotContainKey(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG);
        assertThat(kafka.buildConsumerProperties(null)).doesNotContainKey(SaslConfigs.SASL_MECHANISM);
    }

    private static StandardEnvironment environmentWithProfile() {
        StandardEnvironment environment = new StandardEnvironment();
        environment.setActiveProfiles(MskIamEnvironmentPostProcessor.MODE);
        return environment;
    }

    private static Map<String, Object> clientsFrom(StandardEnvironment environment) {
        new MskIamEnvironmentPostProcessor().postProcessEnvironment(environment, new SpringApplication());
        KafkaProperties kafka = bind(environment);
        Map<String, Object> consumer = kafka.buildConsumerProperties(null);
        Map<String, Object> producer = kafka.buildProducerProperties(null);
        Map<String, Object> admin = kafka.buildAdminProperties(null);
        assertThat(producer).containsAllEntriesOf(iamEntries());
        assertThat(admin).containsAllEntriesOf(iamEntries());
        return consumer;
    }

    private static KafkaProperties bind(StandardEnvironment environment) {
        return Binder.get(environment).bind("spring.kafka", Bindable.of(KafkaProperties.class))
                .orElseGet(KafkaProperties::new);
    }

    private static void assertIam(Map<String, Object> properties) {
        assertThat(properties).containsAllEntriesOf(iamEntries());
    }

    private static Map<String, Object> iamEntries() {
        return Map.of(
                CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL",
                SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM",
                SaslConfigs.SASL_JAAS_CONFIG, MskIamEnvironmentPostProcessor.JAAS,
                SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, MskIamEnvironmentPostProcessor.CALLBACK);
    }
}
