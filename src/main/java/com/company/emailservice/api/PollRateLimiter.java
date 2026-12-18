package com.company.emailservice.api;

import com.company.emailservice.config.ApiSettings;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/**
 * Per-calling-service limit on the two status endpoints.
 *
 * <p>Each service gets its own limiter. At the start of every refresh period the
 * limiter hands out a fixed number of permits and does not save unused ones. A
 * caller that finds the bucket empty is refused at once. The HTTP thread does not
 * wait. The response is 429 with {@code Retry-After} set to the refresh period.
 *
 * <p>This is not the SMTP send limiter. Sending and polling have different budgets.
 */
@Component
public class PollRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(PollRateLimiter.class);

    private final RateLimiterRegistry registry;
    private final Duration refresh;

    /**
     * @param settings permit count and refresh period
     */
    public PollRateLimiter(ApiSettings settings) {
        this.refresh = settings.getLimitRefresh();
        RateLimiterConfig config = RateLimiterConfig.custom()
                .limitForPeriod(settings.getPermitsPerPeriod())
                .limitRefreshPeriod(settings.getLimitRefresh())
                .timeoutDuration(Duration.ZERO)
                .build();
        this.registry = RateLimiterRegistry.of(config);
    }

    /**
     * Takes one permit for this service, or refuses the poll.
     *
     * @param service calling service, from the token
     */
    public void acquire(String service) {
        if (!registry.rateLimiter(service).acquirePermission()) {
            int retryAfter = (int) Math.max(1, refresh.toSeconds());
            log.info("poll limited caller={} retryAfterSeconds={}", service, retryAfter);
            throw new QueryProblem(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "Too many status polls. Wait and try again.",
                    retryAfter);
        }
    }

    /**
     * The limiter for one service. Tests use it to empty the bucket.
     *
     * @param service calling service
     * @return that service's limiter
     */
    public RateLimiter rateLimiter(String service) {
        return registry.rateLimiter(service);
    }
}
