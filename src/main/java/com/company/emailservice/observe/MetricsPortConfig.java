package com.company.emailservice.observe;

import org.apache.catalina.connector.Connector;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Opens a second HTTP port for Prometheus.
 *
 * <p>The API gateway and the internal load balancer forward every path on the
 * application port. Health has to stay there, because that is what the load
 * balancer calls. Prometheus must not be on that port: a caller who can reach
 * the API would be able to read the metrics. This connector is the same
 * process, on {@code email-service.observability.metrics-port} (default 8081).
 * The load balancer does not route to it. Security permits
 * {@code /actuator/prometheus} only when the request arrived on this port.
 */
@Configuration
public class MetricsPortConfig {

    /**
     * @param settings the extra port
     * @return a customizer that adds the connector when a real web server starts
     */
    @Bean
    public WebServerFactoryCustomizer<TomcatServletWebServerFactory> metricsConnector(ObservabilitySettings settings) {
        return factory -> {
            Connector connector = new Connector(TomcatServletWebServerFactory.DEFAULT_PROTOCOL);
            connector.setPort(settings.getMetricsPort());
            factory.addAdditionalTomcatConnectors(connector);
        };
    }
}
