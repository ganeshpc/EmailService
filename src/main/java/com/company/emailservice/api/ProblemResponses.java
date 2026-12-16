package com.company.emailservice.api;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;

/**
 * RFC 7807 problem documents for the API.
 *
 * <p>A problem document is a small JSON body: type, title, status, detail, and
 * the path that failed. Clients can branch on the HTTP status. The detail is a
 * sentence, not an exception class or a stack.
 */
public final class ProblemResponses {

    /** Not constructed; {@link #body} is static. */
    private ProblemResponses() {
    }

    /**
     * @param request the call that failed; its path becomes {@code instance}
     * @param status HTTP status
     * @param detail sentence the caller can show
     * @return the problem body
     */
    public static ProblemDetail body(HttpServletRequest request, HttpStatus status, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(status.getReasonPhrase());
        if (request != null) {
            problem.setInstance(URI.create(request.getRequestURI()));
        }
        return problem;
    }
}
