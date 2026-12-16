package com.company.emailservice;

import com.company.emailservice.config.CapacitySettings;
import com.company.emailservice.config.EmailServiceProperties;
import com.company.emailservice.config.ProtectionSettings;
import com.company.emailservice.config.RetrySettings;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Starts the email service.
 *
 * <p>There is no HTTP server in this slice. The process stays up because the Kafka
 * listener threads are not daemon threads: they keep reading {@code email.events.normal}
 * until the process is stopped. Later slices add a status API on top of the same process.
 */
@SpringBootApplication
@EnableConfigurationProperties({
    EmailServiceProperties.class,
    RetrySettings.class,
    CapacitySettings.class,
    ProtectionSettings.class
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
