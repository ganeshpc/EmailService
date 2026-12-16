package com.company.emailservice.config;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.Profiles;

/**
 * Turns on Amazon MSK IAM authentication for every Kafka client when asked.
 *
 * <p>MSK is the managed Kafka service. IAM authentication means the task role
 * signs each connection, so there is no Kafka password to store. The design
 * prefers that over a username from Secrets Manager. It stays off unless the
 * {@code msk-iam} profile is active or {@code email-service.kafka.auth} is
 * {@code msk-iam}. Local Kafka and the tests speak plaintext and must not
 * pick these properties up.
 *
 * <p>The same four entries are what consumers, producers and the admin client
 * read from {@code spring.kafka.properties}. The callback handler class is
 * supplied by {@code aws-msk-iam-auth} on the classpath. SASL/SCRAM, the other
 * option in the design, is not a profile: an operator sets the SASL properties
 * directly, as {@code docs/configuration.md} describes.
 */
public class MskIamEnvironmentPostProcessor implements EnvironmentPostProcessor {

    /** Profile name and the value of {@code email-service.kafka.auth} that enable IAM. */
    public static final String MODE = "msk-iam";

    /** JAAS login module. The task role supplies the credentials; the line has no password. */
    public static final String JAAS = "software.amazon.msk.auth.iam.IAMLoginModule required;";

    /** Builds the SASL handshake from the task role. */
    public static final String CALLBACK = "software.amazon.msk.auth.iam.IAMClientCallbackHandler";

    /**
     * Adds the IAM client properties when this process should talk to MSK.
     * Runs before beans are created, so the Kafka factories see the values.
     */
    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (!enabled(environment)) {
            return;
        }
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.kafka.properties.security.protocol", "SASL_SSL");
        properties.put("spring.kafka.properties.sasl.mechanism", "AWS_MSK_IAM");
        properties.put("spring.kafka.properties.sasl.jaas.config", JAAS);
        properties.put("spring.kafka.properties.sasl.client.callback.handler.class", CALLBACK);
        environment.getPropertySources().addFirst(new MapPropertySource("msk-iam", properties));
    }

    /**
     * @param environment the process environment, including profiles and env vars
     * @return true when IAM auth should be applied
     */
    static boolean enabled(ConfigurableEnvironment environment) {
        if (environment.acceptsProfiles(Profiles.of(MODE))) {
            return true;
        }
        return MODE.equalsIgnoreCase(environment.getProperty("email-service.kafka.auth", ""));
    }
}
