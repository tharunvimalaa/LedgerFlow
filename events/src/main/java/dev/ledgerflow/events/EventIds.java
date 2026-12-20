package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import java.nio.ByteBuffer;
import java.util.UUID;

/**
 * Deterministic message identity: a name-based UUID (version bits 8, "custom") built from the first 128 bits of
 * SHA-256 over type, tenant and authoritative record id. The same record always yields the same id, so an
 * outbox retry or a replay is recognisably the same message.
 */
final class EventIds {

    private EventIds() {
    }

    static UUID derive(EventType type, TenantId tenant, UUID recordId) {
        String name = CanonicalText.begin("ledgerflow.event-id", LedgerEvent.SCHEMA_VERSION)
                .field("type", type.wireName())
                .field("tenant_id", tenant.value())
                .field("record_id", recordId.toString())
                .build();
        ByteBuffer digest = ByteBuffer.wrap(PayloadHash.sha256(name).bytes());
        long high = (digest.getLong() & 0xFFFFFFFFFFFF0FFFL) | 0x0000000000008000L;   // version 8
        long low = (digest.getLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;    // RFC 4122 variant
        return new UUID(high, low);
    }
}
