package dev.ledgerflow.api.web;

import dev.ledgerflow.persistence.ReconciliationService.FailureKind;
import dev.ledgerflow.persistence.TransientFailures;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.exc.UnrecognizedPropertyException;

/**
 * Every error leaves the API as an RFC 9457 problem ({@code application/problem+json}) with a
 * stable {@code code} ({@link ErrorCode}). Details describe the client's own request only:
 * exception messages, SQL, class names, stack traces and credentials are never included.
 * Unexpected failures are logged here with an {@code error_id} that the response repeats.
 */
@RestControllerAdvice
public class ApiErrorHandler extends ResponseEntityExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(ApiErrorHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Object> api(ApiException e, HttpServletRequest request) {
        return problem(e.code(), e.getMessage(), e.members(), request.getRequestURI());
    }

    /**
     * Anything else is a failure of ours or of the database. Transient database conditions are
     * 503 and safe to retry: every write endpoint is idempotent. All else is 500.
     */
    @ExceptionHandler(Exception.class)
    ResponseEntity<Object> unexpected(Exception e, HttpServletRequest request) {
        String errorId = UUID.randomUUID().toString();
        FailureKind kind = TransientFailures.classify(e);
        if (kind.retryable()) {
            LOG.warn("error_id={} transient failure on {} {}: {}", errorId, request.getMethod(),
                    request.getRequestURI(), kind, e);
            ResponseEntity<Object> response = problem(ErrorCode.SERVICE_UNAVAILABLE,
                    "the database is temporarily unavailable or busy; retrying the same request is safe",
                    Map.of("error_id", errorId), request.getRequestURI());
            return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                    .header(HttpHeaders.RETRY_AFTER, "1").body(response.getBody());
        }
        LOG.error("error_id={} unexpected failure on {} {}", errorId, request.getMethod(), request.getRequestURI(), e);
        return problem(ErrorCode.INTERNAL_ERROR,
                "the request failed unexpectedly; quote error_id when reporting it", Map.of("error_id", errorId),
                request.getRequestURI());
    }

    /** Spring MVC's own exceptions (binding, routing, content negotiation), mapped onto our codes. */
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body, HttpHeaders headers,
                                                             HttpStatusCode statusCode, WebRequest request) {
        String path = request instanceof ServletWebRequest swr ? swr.getRequest().getRequestURI() : null;
        return switch (ex) {
            case MethodArgumentNotValidException invalid -> problemWithErrors(ErrorCode.VALIDATION_FAILED,
                    invalid.getBindingResult().getFieldErrors().stream()
                            .map(f -> new ApiException.FieldError(snakeCase(f.getField()),
                                    String.valueOf(f.getDefaultMessage())))
                            .sorted((a, b) -> a.field().compareTo(b.field()))
                            .toList(), path);
            case HandlerMethodValidationException invalid ->
                    problem(ErrorCode.INVALID_PARAMETER, "a parameter is invalid", Map.of(), path);
            case HttpMessageNotReadableException unreadable -> unreadable(unreadable, path);
            case NoResourceFoundException notFound ->
                    problem(ErrorCode.NOT_FOUND, "no such endpoint", Map.of(), path);
            case HttpRequestMethodNotSupportedException method -> withHeaders(
                    problem(ErrorCode.METHOD_NOT_ALLOWED, "method " + method.getMethod() + " is not supported here",
                            Map.of(), path), headers);
            case HttpMediaTypeNotSupportedException media ->
                    problem(ErrorCode.UNSUPPORTED_MEDIA_TYPE, "send the body as application/json", Map.of(), path);
            case HttpMediaTypeNotAcceptableException media ->
                    problem(ErrorCode.NOT_ACCEPTABLE, "this endpoint produces application/json", Map.of(), path);
            default -> {
                if (statusCode.is5xxServerError()) {
                    String errorId = UUID.randomUUID().toString();
                    LOG.error("error_id={} framework failure on {}", errorId, path, ex);
                    yield problem(ErrorCode.INTERNAL_ERROR, "the request failed unexpectedly; quote error_id when"
                            + " reporting it", Map.of("error_id", errorId), path);
                }
                // Missing or mistyped parameters, missing path variables and similar binding errors.
                yield problem(ErrorCode.INVALID_PARAMETER, "a query or path parameter is missing or has the wrong"
                        + " type", Map.of(), path);
            }
        };
    }

    /** Jackson's view of the body: say which field is wrong and why, in our words, never Jackson's. */
    private ResponseEntity<Object> unreadable(HttpMessageNotReadableException e, String path) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof RequestSizeLimitFilter.TooLargeException) {
                return problem(ErrorCode.PAYLOAD_TOO_LARGE, "the request body exceeds "
                        + RequestSizeLimitFilter.MAX_BODY_BYTES + " bytes", Map.of(), path);
            }
        }
        if (e.getCause() instanceof UnrecognizedPropertyException unknown) {
            return problemWithErrors(ErrorCode.VALIDATION_FAILED,
                    List.of(new ApiException.FieldError(pathOf(unknown), "is not a field of this request")), path);
        }
        if (e.getCause() instanceof MismatchedInputException mismatch && !mismatch.getPath().isEmpty()) {
            String message = mismatch.getTargetType() == MinorUnits.class
                    ? MinorUnits.EXPECTED
                    : "has the wrong JSON type for this field";
            return problemWithErrors(ErrorCode.VALIDATION_FAILED,
                    List.of(new ApiException.FieldError(pathOf(mismatch), message)), path);
        }
        if (e.getCause() == null) {
            return problem(ErrorCode.MALFORMED_REQUEST, "the request body is missing", Map.of(), path);
        }
        return problem(ErrorCode.MALFORMED_REQUEST, "the request body is not a single valid JSON object"
                + " (duplicate keys are not allowed)", Map.of(), path);
    }

    /** Java property name to the JSON name the client sent ({@code externalRef} → {@code external_ref}). */
    static String snakeCase(String javaName) {
        StringBuilder out = new StringBuilder(javaName.length() + 4);
        for (char c : javaName.toCharArray()) {
            if (Character.isUpperCase(c)) {
                out.append('_').append(Character.toLowerCase(c));
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private static String pathOf(JacksonException e) {
        List<String> parts = new ArrayList<>();
        for (JacksonException.Reference ref : e.getPath()) {
            parts.add(ref.getPropertyName() != null ? ref.getPropertyName() : "[" + ref.getIndex() + "]");
        }
        return String.join(".", parts);
    }

    private static ResponseEntity<Object> problemWithErrors(ErrorCode code, List<ApiException.FieldError> errors,
                                                            String path) {
        return problem(code, errors.size() == 1 ? "1 field is invalid" : errors.size() + " fields are invalid",
                Map.of("errors", errors), path);
    }

    private static ResponseEntity<Object> withHeaders(ResponseEntity<Object> response, HttpHeaders headers) {
        HttpHeaders merged = new HttpHeaders();
        merged.putAll(response.getHeaders());
        if (headers != null && headers.getAllow() != null && !headers.getAllow().isEmpty()) {
            merged.setAllow(headers.getAllow());
        }
        return new ResponseEntity<>(response.getBody(), merged, response.getStatusCode());
    }

    static ResponseEntity<Object> problem(ErrorCode code, String detail, Map<String, Object> members, String path) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(code.status(), detail);
        problem.setType(code.type());
        problem.setTitle(code.title());
        if (path != null) {
            problem.setInstance(URI.create(path));
        }
        problem.setProperty("code", code.name());
        members.forEach(problem::setProperty);
        return ResponseEntity.status(code.status()).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem);
    }
}
