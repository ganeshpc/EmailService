package com.emailservice.shared.exception;

/**
 * Custom exception for email service errors.
 */
public class EmailServiceException extends RuntimeException {

    private final String errorCode;

    public EmailServiceException(String message) {
        super(message);
        this.errorCode = "EMAIL_ERROR";
    }

    public EmailServiceException(String message, Throwable cause) {
        super(message, cause);
        this.errorCode = "EMAIL_ERROR";
    }

    public EmailServiceException(String errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }

    public EmailServiceException(String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
