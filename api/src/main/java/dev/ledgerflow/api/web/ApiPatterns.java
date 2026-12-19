package dev.ledgerflow.api.web;

/**
 * Request validation patterns as compile-time constants, for Bean Validation annotations. They
 * must equal {@link dev.ledgerflow.domain.common.Identifiers} and the migrations' CHECK
 * constraints; {@code ApiPatternsTest} enforces that.
 */
public final class ApiPatterns {

    public static final String SOURCE = "^[a-z0-9][a-z0-9._-]{0,62}$";
    public static final String REFERENCE = "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$";
    public static final String TENANT = "^[a-z0-9][a-z0-9-]{0,62}$";

    private ApiPatterns() {
    }
}
