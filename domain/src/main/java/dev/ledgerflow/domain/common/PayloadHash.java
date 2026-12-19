package dev.ledgerflow.domain.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * SHA-256 digest of a canonical payload. Used to tell an identical retry (same identity, same hash)
 * from conflicting reuse of an identity (same identity, different hash).
 */
public final class PayloadHash {

    public static final int LENGTH = 32;

    private final byte[] bytes;

    private PayloadHash(byte[] bytes) {
        this.bytes = bytes;
    }

    public static PayloadHash of(byte[] bytes) {
        Objects.requireNonNull(bytes, "hash");
        if (bytes.length != LENGTH) {
            throw new IllegalArgumentException("payload hash must be " + LENGTH + " bytes, got " + bytes.length);
        }
        return new PayloadHash(bytes.clone());
    }

    /** Hashes a canonical string representation (the caller defines and documents the canonical form). */
    public static PayloadHash sha256(String canonical) {
        Objects.requireNonNull(canonical, "canonical");
        try {
            return new PayloadHash(MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }

    public byte[] bytes() {
        return bytes.clone();
    }

    public String hex() {
        return HexFormat.of().formatHex(bytes);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PayloadHash other && MessageDigest.isEqual(bytes, other.bytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
        return "sha256:" + hex();
    }
}
