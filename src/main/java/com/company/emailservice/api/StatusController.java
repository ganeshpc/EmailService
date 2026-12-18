package com.company.emailservice.api;

import com.company.emailservice.config.ApiSettings;
import com.company.emailservice.status.SendStatusRepository;
import com.company.emailservice.status.StatusView;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Polling API for publishers. There is no callback and no status topic.
 *
 * <p>Who may call: the service named by the authentication. In {@code jwt} mode
 * that name is a token claim. In {@code gateway-iam} mode it is the service
 * mapped from the caller's role. That name is the only tenant. A caller reads
 * its own rows and no one else's.
 * A non-owner and an unknown event id both get 404 with the same body, so the
 * response does not reveal that some other service's id exists.
 *
 * <p>Both endpoints take one permit from that service's poll limiter. A bad
 * token never reaches this class (401 from the filter). Publishers should poll
 * with backoff. A 429 carries {@code Retry-After}.
 */
@RestController
public class StatusController {

    private static final Set<String> STATUSES = Set.of("PENDING", "SENT", "FAILED");

    private static final String NOT_VISIBLE = "No status for that event.";

    private final SendStatusRepository statuses;
    private final PollRateLimiter limiter;
    private final ApiSettings api;

    /**
     * @param statuses status rows
     * @param limiter per-service poll limit
     * @param api page size and the longest time range
     */
    public StatusController(SendStatusRepository statuses, PollRateLimiter limiter, ApiSettings api) {
        this.statuses = statuses;
        this.limiter = limiter;
        this.api = api;
    }

    /**
     * Status of one email.
     *
     * <p>Input: path {@code eventId}. The caller is the token's service name.
     * Output: the row ({@link StatusView}) when that service owns it.
     * {@code messageId} is the stored Message-ID, or null when the row has none.
     * Errors: 401 no usable token, 404 unknown id or another service's id,
     * 429 over the poll limit.
     *
     * @param eventId event id
     * @param authentication caller; the name is the service
     * @return the row
     */
    @GetMapping("/emails/{eventId}/status")
    public StatusView status(@PathVariable String eventId, Authentication authentication) {
        String caller = authentication.getName();
        limiter.acquire(caller);
        return statuses.findVisible(eventId, caller)
                .orElseThrow(() -> new QueryProblem(HttpStatus.NOT_FOUND, NOT_VISIBLE));
    }

    /**
     * This caller's rows in a time window, newest first.
     *
     * <p>Inputs: {@code from} and {@code to} (ISO-8601 instants, both required,
     * inclusive, {@code to - from} at most {@code email-service.api.max-range}),
     * optional {@code status} (default {@code FAILED}; {@code PENDING} and
     * {@code SENT} are allowed), {@code page} (default 0) and {@code size}
     * (default 50, capped). The query filters {@code source_service} then
     * {@code updated_at}, which is the {@code (source_service, updated_at)} index,
     * and breaks ties on {@code event_id} so a page boundary does not skip a row.
     * Output: {@link FailurePage}. Errors: 400 for a bad window, status, page or
     * size, 401, 429. Each item includes {@code messageId}, null when that row
     * has none. The caller cannot ask for another service's rows; there is
     * no service parameter.
     *
     * @param from window start, inclusive
     * @param to window end, inclusive
     * @param status status filter, or null for {@code FAILED}
     * @param page zero-based page, or null for 0
     * @param size page size, or null for the default
     * @param authentication caller
     * @return one page
     */
    @GetMapping("/emails/failures")
    public FailurePage failures(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer size,
            Authentication authentication) {
        String caller = authentication.getName();
        limiter.acquire(caller);
        Instant start = parseInstant(from, "from");
        Instant end = parseInstant(to, "to");
        if (start.isAfter(end)) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "from must be at or before to");
        }
        Duration span = Duration.between(start, end);
        if (span.compareTo(api.getMaxRange()) > 0) {
            throw new QueryProblem(
                    HttpStatus.BAD_REQUEST,
                    "from and to span more than " + api.getMaxRange());
        }
        String chosen = status == null || status.isBlank()
                ? "FAILED"
                : status.trim().toUpperCase(Locale.ROOT);
        if (!STATUSES.contains(chosen)) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "status must be PENDING, SENT or FAILED");
        }
        int pageNumber = page == null ? 0 : page;
        int pageSize = size == null ? api.getDefaultPageSize() : size;
        if (pageNumber < 0) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "page must be 0 or greater");
        }
        if (pageSize < 1 || pageSize > api.getMaxPageSize()) {
            throw new QueryProblem(
                    HttpStatus.BAD_REQUEST,
                    "size must be from 1 to " + api.getMaxPageSize());
        }
        int offset;
        try {
            offset = Math.multiplyExact(pageNumber, pageSize);
        } catch (ArithmeticException ex) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, "page is too large");
        }
        return new FailurePage(
                pageNumber,
                pageSize,
                statuses.list(caller, start, end, chosen, pageSize, offset));
    }

    /** Requires an ISO-8601 instant and answers 400 otherwise, so a bad window never reaches the query. */
    private static Instant parseInstant(String raw, String name) {
        if (raw == null || raw.isBlank()) {
            throw new QueryProblem(HttpStatus.BAD_REQUEST, name + " is required (ISO-8601 instant)");
        }
        try {
            return Instant.parse(raw);
        } catch (DateTimeParseException ex) {
            throw new QueryProblem(
                    HttpStatus.BAD_REQUEST,
                    name + " must be an ISO-8601 instant, for example 2026-12-17T00:00:00Z");
        }
    }
}
