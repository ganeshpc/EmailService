package com.company.emailservice.api;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * Turns status-API failures into problem documents.
 *
 * <p>Framework-level errors (a path that does not exist, a body we cannot read)
 * use Spring's problem-details support. This class covers the cases the status
 * endpoints raise themselves. A 401 from a bad token is written by the security
 * filter, because that failure happens before a controller runs.
 */
@RestControllerAdvice
public class ApiErrors {

    /**
     * Bad parameters, a hidden or unknown event, or a poll that exceeded the limit.
     *
     * @param problem the rejection
     * @param request the call that failed
     * @return the problem document, plus {@code Retry-After} on 429
     */
    @ExceptionHandler(QueryProblem.class)
    public ResponseEntity<ProblemDetail> queryProblem(QueryProblem problem, HttpServletRequest request) {
        ProblemDetail body = ProblemResponses.body(request, problem.status(), problem.getMessage());
        ResponseEntity.BodyBuilder response = ResponseEntity.status(problem.status())
                .contentType(MediaType.APPLICATION_PROBLEM_JSON);
        if (problem.retryAfterSeconds() != null) {
            response.header(HttpHeaders.RETRY_AFTER, Integer.toString(problem.retryAfterSeconds()));
        }
        return response.body(body);
    }

    /**
     * A path or query number was not an integer. The message names that parameter.
     *
     * @param ignored the mismatch; the message names the internal parameter and is not returned
     * @param request the call that failed
     * @return 400
     */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ProblemDetail> typeMismatch(
            MethodArgumentTypeMismatchException ignored, HttpServletRequest request) {
        String name = ignored.getName() == null ? "value" : ignored.getName();
        ProblemDetail body = ProblemResponses.body(
                request, HttpStatus.BAD_REQUEST, name + " must be a whole number");
        return ResponseEntity.badRequest()
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(body);
    }
}
