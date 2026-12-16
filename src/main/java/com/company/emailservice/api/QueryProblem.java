package com.company.emailservice.api;

import org.springframework.http.HttpStatus;

/**
 * A status-API rejection with an HTTP status and a sentence the caller can read.
 *
 * <p>The handler turns it into an RFC 7807 problem document. {@code retryAfterSeconds}
 * is set only for 429, and becomes the {@code Retry-After} header.
 */
public final class QueryProblem extends RuntimeException {

    private final HttpStatus status;
    private final Integer retryAfterSeconds;

    /**
     * @param status HTTP status
     * @param detail sentence for the problem document; not a stack trace
     */
    public QueryProblem(HttpStatus status, String detail) {
        this(status, detail, null);
    }

    /**
     * @param status HTTP status
     * @param detail sentence for the problem document
     * @param retryAfterSeconds seconds the caller should wait, or null
     */
    public QueryProblem(HttpStatus status, String detail, Integer retryAfterSeconds) {
        super(detail);
        this.status = status;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    /** @return HTTP status */
    public HttpStatus status() {
        return status;
    }

    /** @return seconds for {@code Retry-After}, or null when this is not a 429 */
    public Integer retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
