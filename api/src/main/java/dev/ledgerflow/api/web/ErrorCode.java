package dev.ledgerflow.api.web;

import java.net.URI;
import java.util.Locale;
import org.springframework.http.HttpStatus;

/**
 * Every error the API returns, with its HTTP status. The {@code code} member of the problem body
 * is one of these names, and its {@code type} is {@code urn:ledgerflow:problem:<code-in-kebab-case>}.
 * Codes are stable; their titles and details are for people.
 */
public enum ErrorCode {
    VALIDATION_FAILED(HttpStatus.BAD_REQUEST, "Request validation failed"),
    MALFORMED_REQUEST(HttpStatus.BAD_REQUEST, "Malformed request body"),
    INVALID_PARAMETER(HttpStatus.BAD_REQUEST, "Invalid query or path parameter"),
    INVALID_CURSOR(HttpStatus.BAD_REQUEST, "Invalid pagination cursor"),
    TENANT_REQUIRED(HttpStatus.BAD_REQUEST, "Tenant header required"),
    INVALID_TENANT(HttpStatus.BAD_REQUEST, "Invalid tenant id"),
    UNKNOWN_TENANT(HttpStatus.BAD_REQUEST, "Unknown tenant"),
    NOT_FOUND(HttpStatus.NOT_FOUND, "Not found"),
    METHOD_NOT_ALLOWED(HttpStatus.METHOD_NOT_ALLOWED, "Method not allowed"),
    NOT_ACCEPTABLE(HttpStatus.NOT_ACCEPTABLE, "Not acceptable"),
    PAYLOAD_TOO_LARGE(HttpStatus.CONTENT_TOO_LARGE, "Request body too large"),
    UNSUPPORTED_MEDIA_TYPE(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "Unsupported media type"),
    INVOICE_CONFLICT(HttpStatus.CONFLICT, "Invoice identity reused with different content"),
    PAYMENT_CONFLICT(HttpStatus.CONFLICT, "Payment identity reused with different content"),
    EVENT_ID_CONFLICT(HttpStatus.CONFLICT, "Event id reused with a different payload"),
    SERVICE_UNAVAILABLE(HttpStatus.SERVICE_UNAVAILABLE, "Temporarily unavailable"),
    INTERNAL_ERROR(HttpStatus.INTERNAL_SERVER_ERROR, "Internal error");

    private final HttpStatus status;
    private final String title;

    ErrorCode(HttpStatus status, String title) {
        this.status = status;
        this.title = title;
    }

    public HttpStatus status() {
        return status;
    }

    public String title() {
        return title;
    }

    public URI type() {
        return URI.create("urn:ledgerflow:problem:" + name().toLowerCase(Locale.ROOT).replace('_', '-'));
    }
}
