package dev.ledgerflow.api.web;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An expected, client-visible failure. The message becomes the problem's {@code detail}, so it
 * must never contain internal information. Extra members are added to the problem body as given.
 */
public class ApiException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** One rejected field, named as it appears in the JSON request (snake_case) or as the parameter. */
    public record FieldError(String field, String message) {
        public FieldError {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(message, "message");
        }
    }

    private final ErrorCode code;
    private final transient Map<String, Object> members;

    public ApiException(ErrorCode code, String detail) {
        this(code, detail, Map.of());
    }

    public ApiException(ErrorCode code, String detail, Map<String, Object> members) {
        super(Objects.requireNonNull(detail, "detail"), null, false, false);
        this.code = Objects.requireNonNull(code, "code");
        this.members = new LinkedHashMap<>(members);
    }

    public static ApiException validation(List<FieldError> errors) {
        return new ApiException(ErrorCode.VALIDATION_FAILED,
                errors.size() == 1 ? "1 field is invalid" : errors.size() + " fields are invalid",
                Map.of("errors", List.copyOf(errors)));
    }

    public static ApiException invalidParameter(String parameter, String message) {
        return new ApiException(ErrorCode.INVALID_PARAMETER, "parameter '" + parameter + "' " + message,
                Map.of("errors", List.of(new FieldError(parameter, message))));
    }

    public static ApiException notFound(String what) {
        return new ApiException(ErrorCode.NOT_FOUND, what + " not found in this tenant");
    }

    public ErrorCode code() {
        return code;
    }

    public Map<String, Object> members() {
        return Collections.unmodifiableMap(members);
    }
}
