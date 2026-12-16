package com.company.emailservice;

import com.company.emailservice.config.ApiSettings;
import com.company.emailservice.config.AttachmentSettings;
import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.FairnessSettings;
import com.company.emailservice.config.ProtectionSettings;
import com.company.emailservice.config.RetentionSettings;
import com.company.emailservice.config.RetrySettings;
import com.company.emailservice.config.SecuritySettings;
import com.company.emailservice.config.TemplateSettings;
import com.company.emailservice.observe.ObservabilitySettings;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Starts the email service.
 *
 * <p>Kafka listeners keep the process reading {@code email.events.normal} and
 * {@code email.events.high}. The same process serves the status API and the
 * template registry. Callers authenticate with a bearer token, not a local user
 * account, so the generated-password user auto-config is off.
 */
@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)
@EnableConfigurationProperties({
    EmailServiceProperties.class,
    AttachmentSettings.class,
    RetrySettings.class,
    CapacitySettings.class,
    ProtectionSettings.class,
    SecuritySettings.class,
    ApiSettings.class,
    RetentionSettings.class,
    TemplateSettings.class,
    ObservabilitySettings.class,
    FairnessSettings.class
})
public class EmailServiceApplication {

    /**
     * Boots Spring and blocks on the listener threads.
     *
     * @param args program arguments, including {@code --spring.profiles.active=local}
     */
    public static void main(String[] args) {
        SpringApplication.run(EmailServiceApplication.class, args);
    }
}
