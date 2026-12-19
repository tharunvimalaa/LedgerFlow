package dev.ledgerflow.api.web;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Converts already present, Bean-validated request fields into domain values, collecting every
 * field error before failing once with {@link ErrorCode#VALIDATION_FAILED}. Domain constructors
 * validate again afterwards; this class only makes the errors precise and field-named.
 */
public final class RequestFields {

    private final List<ApiException.FieldError> errors = new ArrayList<>();

    public void reject(String field, String message) {
        errors.add(new ApiException.FieldError(field, message));
    }

    /** A strictly positive amount; null if invalid (an error is recorded). */
    public Money positiveAmount(String field, MinorUnits amount, CurrencyCode currency) {
        if (amount.value() <= 0) {
            reject(field, "must be positive");
            return null;
        }
        return currency == null ? null : Money.ofMinor(amount.value(), currency);
    }

    /** A supported currency; null if invalid (an error is recorded). */
    public CurrencyCode currency(String field, String code) {
        for (CurrencyCode c : CurrencyCode.values()) {
            if (c.name().equals(code)) {
                return c;
            }
        }
        reject(field, "must be one of " + Arrays.toString(CurrencyCode.values()));
        return null;
    }

    /** An RFC 3339 timestamp within the canonical range at microsecond precision; null if absent or invalid. */
    public Instant timestamp(String field, String text) {
        if (text == null) {
            return null;
        }
        Instant parsed;
        try {
            parsed = JsonValues.parseTimestamp(text);
        } catch (IllegalArgumentException e) {
            reject(field, e.getMessage());
            return null;
        }
        try {
            return CanonicalText.requireCanonicalInstant(field, parsed);
        } catch (IllegalArgumentException e) {
            reject(field, "must have at most microsecond precision and lie between "
                    + CanonicalText.EARLIEST + " and " + CanonicalText.LATEST);
            return null;
        }
    }

    public boolean hasErrors() {
        return !errors.isEmpty();
    }

    public void throwIfAny() {
        if (!errors.isEmpty()) {
            throw ApiException.validation(errors);
        }
    }
}
