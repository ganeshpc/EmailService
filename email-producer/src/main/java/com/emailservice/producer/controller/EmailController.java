package com.emailservice.producer.controller;

import com.emailservice.producer.model.ApiResponse;
import com.emailservice.producer.model.EmailBatchRequest;
import com.emailservice.producer.model.EmailRequest;
import com.emailservice.producer.model.EmailSendResponse;
import com.emailservice.producer.service.EmailProducerService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * REST Controller for email operations.
 */
@RestController
@RequestMapping("/api/v1/emails")
@Tag(name = "Email API", description = "Endpoints for sending email notifications via Kafka")
public class EmailController {

    private static final Logger logger = LoggerFactory.getLogger(EmailController.class);

    private final EmailProducerService emailProducerService;

    public EmailController(EmailProducerService emailProducerService) {
        this.emailProducerService = emailProducerService;
    }

    /**
     * Send a single email.
     *
     * @param request the email request
     * @return response with event ID
     */
    @Operation(
            summary = "Send a single email",
            description = "Submits a single email request to be processed and sent via Kafka. " +
                    "The email will be queued and processed asynchronously."
    )
    @io.swagger.v3.oas.annotations.responses.ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "202", description = "Email request accepted for processing",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class))),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "400", description = "Invalid request - validation failed",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class))),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "500", description = "Internal server error",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class)))
    })
    @PostMapping
    public ResponseEntity<ApiResponse<EmailSendResponse>> sendEmail(
            @Parameter(description = "Email request details", required = true)
            @Valid @RequestBody EmailRequest request) {

        logger.info("Received email send request: to={}, subject={}",
                maskEmail(request.getTo()), request.getSubject());

        EmailSendResponse response = emailProducerService.sendEmail(request);

        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(ApiResponse.success("Email request accepted for processing", response));
    }

    /**
     * Send batch emails.
     *
     * @param batchRequest the batch email request
     * @return list of responses with event IDs
     */
    @Operation(
            summary = "Send batch emails",
            description = "Submits multiple email requests in a single batch to be processed via Kafka. " +
                    "Maximum batch size is 100 emails. All emails in the batch are processed asynchronously."
    )
    @io.swagger.v3.oas.annotations.responses.ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "202", description = "Batch email request accepted for processing",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class))),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "400", description = "Invalid request - validation failed or batch too large",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class))),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "500", description = "Internal server error",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class)))
    })
    @PostMapping("/batch")
    public ResponseEntity<ApiResponse<List<EmailSendResponse>>> sendBatchEmails(
            @Parameter(description = "Batch email request containing list of emails", required = true)
            @Valid @RequestBody EmailBatchRequest batchRequest) {

        logger.info("Received batch email send request with {} emails", batchRequest.getEmails().size());

        List<EmailSendResponse> responses = emailProducerService.sendBatchEmails(batchRequest);

        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(ApiResponse.success("Batch email request accepted for processing", responses));
    }

    /**
     * Health check endpoint.
     */
    @Operation(
            summary = "Health check",
            description = "Check if the Email Producer Service is running and healthy"
    )
    @io.swagger.v3.oas.annotations.responses.ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Service is healthy",
                    content = @Content(schema = @Schema(implementation = ApiResponse.class)))
    })
    @GetMapping("/health")
    public ResponseEntity<ApiResponse<String>> health() {
        return ResponseEntity.ok(ApiResponse.success("Email Producer Service is running"));
    }

    /**
     * Handle validation exceptions.
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiResponse<Void>> handleValidationExceptions(
            MethodArgumentNotValidException ex) {

        Map<String, String> errors = new HashMap<>();
        ex.getBindingResult().getAllErrors().forEach(error -> {
            String fieldName = ((FieldError) error).getField();
            String errorMessage = error.getDefaultMessage();
            errors.put(fieldName, errorMessage);
        });

        logger.warn("Validation failed: {}", errors);

        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.error("Validation failed", List.of(errors.toString())));
    }

    /**
     * Mask email for logging.
     */
    private String maskEmail(String email) {
        if (email == null || email.isEmpty() || !email.contains("@")) {
            return "***";
        }
        String[] parts = email.split("@");
        String local = parts[0];
        if (local.length() <= 2) {
            return "***@" + parts[1];
        }
        return local.charAt(0) + "***" + local.charAt(local.length() - 1) + "@" + parts[1];
    }
}
