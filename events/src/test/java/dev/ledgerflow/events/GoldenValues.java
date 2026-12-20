package dev.ledgerflow.events;

/** Pinned outputs of the v1 identity and digest algorithms, computed independently in Python (ADR-0013). Changing them requires a new schema version. */
final class GoldenValues {
    static final String INVOICE_EVENT_ID = "174eb5dd-a758-843a-ac02-c29e307b70dd";
    static final String INVOICE_DIGEST = "b097f273ce862b2fa3dda018e41cb3b97b9442fd927789c64b65441ed3963879";

    private GoldenValues() {
    }
}
