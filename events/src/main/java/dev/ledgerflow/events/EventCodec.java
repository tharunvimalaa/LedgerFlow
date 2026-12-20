package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventContractException.Reason;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Writes and strictly reads contract version 1 (ADR-0013). Serialisation is byte-for-byte deterministic: a fixed
 * field order, no whitespace. Parsing is a hand-written validation over the JSON tree: it rejects unknown fields,
 * duplicate keys, trailing content, wrong JSON types and non-canonical values rather than coercing them.
 */
public final class EventCodec {

    /** A notification is a few hundred bytes. Anything larger is not a v1 notification. */
    public static final int MAX_MESSAGE_BYTES = 4096;

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private static final Set<String> TOP_COMMON = Set.of("schema_version", "type", "event_id", "tenant_id", "recorded_at",
            "record", "payload_sha256");

    private EventCodec() {
    }

    static CanonicalText common(LedgerEvent e) {
        return CanonicalText.begin("ledgerflow.event", LedgerEvent.SCHEMA_VERSION)
                .field("type", e.type().wireName())
                .field("event_id", e.eventId().toString())
                .field("tenant_id", e.tenantId().value())
                .field("recorded_at", CanonicalText.timestamp(e.recordedAt()))
                .field("record.id", e.recordId().toString())
                .field("record.hash", e.recordHash().hex());
    }

    // ---- write ---------------------------------------------------------------------------------------------

    public static byte[] serialize(LedgerEvent e) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("schema_version", LedgerEvent.SCHEMA_VERSION);
        root.put("type", e.type().wireName());
        root.put("event_id", e.eventId().toString());
        root.put("tenant_id", e.tenantId().value());
        root.put("recorded_at", CanonicalText.timestamp(e.recordedAt()));
        root.putObject("record").put("id", e.recordId().toString()).put("hash", e.recordHash().hex());
        switch (e) {
            case InvoiceCreated i -> putRef(root, "invoice", i.invoice());
            case PaymentReceived p -> {
                ObjectNode pay = root.putObject("payment");
                pay.put("source", p.payment().source()).put("ref", p.payment().ref())
                        .put("transport_event_id", p.transportEventId());
                if (p.invoice() == null) {
                    root.putNull("invoice");
                } else {
                    ObjectNode inv = root.putObject("invoice");
                    if (p.invoice().source() == null) {
                        inv.putNull("source");
                    } else {
                        inv.put("source", p.invoice().source());
                    }
                    inv.put("ref", p.invoice().ref());
                }
            }
        }
        root.put("payload_sha256", e.payloadDigest().hex());
        return MAPPER.writeValueAsBytes(root);
    }

    public static byte[] keyBytes(LedgerEvent e) {
        return e.partitionKey().getBytes(StandardCharsets.UTF_8);
    }

    private static void putRef(ObjectNode root, String name, SourceRef ref) {
        root.putObject(name).put("source", ref.source()).put("ref", ref.ref());
    }

    // ---- read ----------------------------------------------------------------------------------------------

    /**
     * Validates one Kafka record and returns the event. {@code expected} is the type the topic carries;
     * {@code key} is the record key as received (null is a violation: routing would be undefined).
     *
     * @throws EventContractException for every violation; each is permanent (do not retry the same bytes)
     */
    public static LedgerEvent parse(EventType expected, byte[] key, byte[] value) {
        if (value == null || value.length == 0) {
            throw new EventContractException(Reason.MALFORMED_JSON, "empty value");
        }
        if (value.length > MAX_MESSAGE_BYTES) {
            throw new EventContractException(Reason.TOO_LARGE, value.length + " bytes");
        }
        JsonNode root = readTree(value);
        if (!root.isObject()) {
            throw new EventContractException(Reason.MALFORMED_JSON, "top level must be an object");
        }
        // Version first: a later version may add or rename fields, so its other fields are not judged by v1 rules.
        JsonNode versionNode = require(root, "schema_version");
        if (!versionNode.isInt()) {
            throw invalid("schema_version", "must be an integer");
        }
        if (versionNode.intValue() != LedgerEvent.SCHEMA_VERSION) {
            throw new EventContractException(Reason.UNSUPPORTED_VERSION,
                    "schema_version " + versionNode.intValue() + " (supported: " + LedgerEvent.SCHEMA_VERSION + ")");
        }
        EventType type = EventType.fromWireName(text(root, "type"))
                .orElseThrow(() -> new EventContractException(Reason.UNKNOWN_TYPE, "type " + text(root, "type")));
        if (type != expected) {
            throw new EventContractException(Reason.WRONG_TOPIC_TYPE, type.wireName() + " on a " + expected.wireName() + " topic");
        }
        rejectUnknown(root, type == EventType.INVOICE_CREATED ? union(TOP_COMMON, "invoice") : union(TOP_COMMON, "payment", "invoice"), "$");

        UUID eventId = uuid(root, "event_id");
        TenantId tenant = tenant(text(root, "tenant_id"));
        Instant recordedAt = timestamp(text(root, "recorded_at"));
        JsonNode record = object(root, "record", Set.of("id", "hash"));
        UUID recordId = uuid(record, "id");
        PayloadHash recordHash = hash(record, "hash", "record.hash");

        LedgerEvent event;
        try {
            event = switch (type) {
                case INVOICE_CREATED -> new InvoiceCreated(eventId, tenant, recordedAt, recordId, recordHash,
                        ref(object(root, "invoice", Set.of("source", "ref")), "invoice"));
                case PAYMENT_RECEIVED -> {
                    JsonNode pay = object(root, "payment", Set.of("source", "ref", "transport_event_id"));
                    JsonNode inv = require(root, "invoice");
                    yield new PaymentReceived(eventId, tenant, recordedAt, recordId, recordHash,
                            ref(pay, "payment"), text(pay, "transport_event_id"),
                            inv.isNull() ? null : claim(object(root, "invoice", Set.of("source", "ref"))));
                }
            };
        } catch (IllegalArgumentException | NullPointerException e) {
            throw invalid("value", e.getMessage());
        }

        if (!EventIds.derive(type, tenant, recordId).equals(eventId)) {
            throw new EventContractException(Reason.IDENTITY_MISMATCH, "event_id is not derived from type, tenant and record id");
        }
        PayloadHash claimed = hash(root, "payload_sha256", "payload_sha256");
        if (!claimed.equals(event.payloadDigest())) {
            throw new EventContractException(Reason.INTEGRITY_MISMATCH, "payload_sha256 does not match the content");
        }
        if (key == null || !MessageDigest.isEqual(key, keyBytes(event))) {
            throw new EventContractException(Reason.KEY_MISMATCH, "record key is not the contract partition key");
        }
        return event;
    }

    private static JsonNode readTree(byte[] value) {
        try {
            return MAPPER.readTree(value);
        } catch (JacksonException e) {
            throw new EventContractException(Reason.MALFORMED_JSON, e.getOriginalMessage());
        }
    }

    private static JsonNode require(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null) {
            throw new EventContractException(Reason.MISSING_FIELD, field);
        }
        return v;
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = require(node, field);
        if (!v.isString()) {
            throw invalid(field, "must be a string");
        }
        return v.stringValue();
    }

    private static JsonNode object(JsonNode node, String field, Set<String> allowed) {
        JsonNode v = require(node, field);
        if (!v.isObject()) {
            throw invalid(field, "must be an object");
        }
        rejectUnknown(v, allowed, field);
        return v;
    }

    private static void rejectUnknown(JsonNode node, Set<String> allowed, String where) {
        for (String name : node.propertyNames()) {
            if (!allowed.contains(name)) {
                throw new EventContractException(Reason.UNKNOWN_FIELD, where + "." + name);
            }
        }
    }

    private static Set<String> union(Set<String> base, String... more) {
        var all = new java.util.HashSet<>(base);
        all.addAll(Set.of(more));
        return all;
    }

    private static UUID uuid(JsonNode node, String field) {
        String s = text(node, field);
        try {
            UUID u = UUID.fromString(s);
            if (!u.toString().equals(s)) {
                throw invalid(field, "must be a lower-case canonical UUID");
            }
            return u;
        } catch (IllegalArgumentException e) {
            throw invalid(field, "not a UUID");
        }
    }

    private static TenantId tenant(String s) {
        try {
            return TenantId.of(s);
        } catch (IllegalArgumentException e) {
            throw invalid("tenant_id", "invalid format");
        }
    }

    private static Instant timestamp(String s) {
        try {
            Instant i = Instant.parse(s);
            if (!CanonicalText.timestamp(i).equals(s)) {
                throw invalid("recorded_at", "must be UTC with exactly six fractional digits");
            }
            return i;
        } catch (DateTimeParseException | IllegalArgumentException e) {
            throw invalid("recorded_at", "not a canonical timestamp");
        }
    }

    private static PayloadHash hash(JsonNode node, String field, String label) {
        String s = text(node, field);
        if (s.length() != 2 * PayloadHash.LENGTH || !s.equals(s.toLowerCase(java.util.Locale.ROOT))) {
            throw invalid(label, "must be 64 lower-case hex digits");
        }
        try {
            return PayloadHash.of(HexFormat.of().parseHex(s));
        } catch (IllegalArgumentException e) {
            throw invalid(label, "must be 64 lower-case hex digits");
        }
    }

    private static SourceRef ref(JsonNode node, String label) {
        try {
            return new SourceRef(text(node, "source"), text(node, "ref"));
        } catch (IllegalArgumentException e) {
            throw invalid(label, e.getMessage());
        }
    }

    /** source may be an explicit null (unqualified reference); a missing source key is a violation. */
    private static InvoiceClaim claim(JsonNode node) {
        JsonNode source = require(node, "source");
        try {
            if (source.isNull()) {
                return InvoiceClaim.unqualified(text(node, "ref"));
            }
            return new InvoiceClaim(text(node, "source"), text(node, "ref"));
        } catch (IllegalArgumentException e) {
            throw invalid("invoice", e.getMessage());
        }
    }

    private static EventContractException invalid(String field, String why) {
        return new EventContractException(Reason.INVALID_FIELD, field + ": " + why);
    }
}
