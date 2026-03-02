package com.emailservice.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Email Producer Application - Dummy service that accepts email requests via API
 * and publishes them to Kafka topic.
 */
@SpringBootApplication
public class EmailProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(EmailProducerApplication.class, args);
    }
}
