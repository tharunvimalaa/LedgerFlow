package dev.ledgerflow.domain.common;

import java.security.SecureRandom;
import java.time.Clock;
import java.util.UUID;

/**
 * UUID version 7 generator (RFC 9562): 48-bit Unix millisecond timestamp, then random bits.
 * Time-ordered ids keep B-tree inserts local. Ordering between ids created in the same
 * millisecond is not guaranteed and nothing may depend on it.
 */
public final class Ids {

    private static final SecureRandom RANDOM = new SecureRandom();

    private Ids() {
    }

    public static UUID newId() {
        return newId(Clock.systemUTC());
    }

    public static UUID newId(Clock clock) {
        long millis = clock.millis();
        byte[] rnd = new byte[10];
        RANDOM.nextBytes(rnd);

        long msb = (millis & 0xFFFF_FFFF_FFFFL) << 16;
        msb |= 0x7000L;                                   // version 7
        msb |= ((rnd[0] & 0x0FL) << 8) | (rnd[1] & 0xFFL); // 12 random bits (rand_a)

        long lsb = 0x8000_0000_0000_0000L;                // variant 10xx
        lsb |= (rnd[2] & 0x3FL) << 56;
        for (int i = 3; i < 10; i++) {
            lsb |= (rnd[i] & 0xFFL) << (8 * (9 - i));
        }
        return new UUID(msb, lsb);
    }
}
