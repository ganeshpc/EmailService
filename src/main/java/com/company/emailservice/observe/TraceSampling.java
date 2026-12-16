package com.company.emailservice.observe;

import io.micrometer.observation.ObservationPredicate;
import io.micrometer.observation.ObservationRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

/**
 * Keeps actuator scrapes and scheduled tasks out of traces.
 *
 * <p>Returning false makes that observation a no-op, so no span is exported.
 * The scheduled method still runs, and the meters it writes (lag, dead letters)
 * are unchanged. An actuator request on either port is recognized from the
 * request URI, including the security observations created while it is handled.
 * HTTP API requests and Kafka event observations are left alone.
 */
@Configuration
public class TraceSampling {

    /**
     * @return a predicate Boot adds to the {@link ObservationRegistry}
     */
    @Bean
    ObservationPredicate skipActuatorAndScheduledTasks() {
        return (name, context) -> !noisy(name, requestPath(context));
    }

    /**
     * @param name observation name or span name
     * @param path request path when this observation is for an HTTP call; otherwise null
     * @return true when the observation should not be traced
     */
    static boolean noisy(String name, String path) {
        if (path != null && path.startsWith("/actuator")) {
            return true;
        }
        if (name == null) {
            return false;
        }
        return name.startsWith("task ") || name.startsWith("tasks.scheduled");
    }

    /** HTTP path when this observation is a request, or null so a Kafka span is kept. */
    private static String requestPath(io.micrometer.observation.Observation.Context context) {
        if (context instanceof ServerRequestObservationContext server) {
            return server.getCarrier().getRequestURI();
        }
        if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attributes) {
            HttpServletRequest request = attributes.getRequest();
            return request.getRequestURI();
        }
        return null;
    }
}
