package com.emailservice.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Email Consumer Application - Service that consumes email events from Kafka
 * and sends emails using configured email server.
 */
@SpringBootApplication
public class EmailConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(EmailConsumerApplication.class, args);
    }
}
