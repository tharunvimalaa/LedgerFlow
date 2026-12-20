package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.Identifiers;

/** A source-qualified external reference: the same shape as the {@code (source, external_ref)} keys in PostgreSQL. */
public record SourceRef(String source, String ref) {

    public SourceRef {
        Identifiers.requireSource(source);
        Identifiers.requireReference("ref", ref);
    }
}
