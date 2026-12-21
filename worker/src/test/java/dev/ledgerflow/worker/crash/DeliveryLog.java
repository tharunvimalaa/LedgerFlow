package dev.ledgerflow.worker.crash;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * Stage 2F: an append-only file in which a test-only reconciliation worker process records every delivery it handled
 * ({@code topic partition offset event_id result}), written after the processor returned, so after its database work
 * committed. It is evidence of <em>delivery</em> (at least once), never of a financial effect: the effect is checked in
 * PostgreSQL. Test sources only.
 */
public final class DeliveryLog {

    /** One handled delivery. {@code result} is the processor's result type, e.g. Completed or AlreadyComplete. */
    public record Entry(String topic, int partition, long offset, String eventId, String result) {
    }

    private final Path file;

    public DeliveryLog(Path file) {
        this.file = file;
    }

    public synchronized void append(String topic, int partition, long offset, String eventId, String result) {
        try {
            Files.writeString(file, topic + " " + partition + " " + offset + " " + eventId + " " + result + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND,
                    StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Every complete line (a line still being written by a live process is ignored). */
    public static List<Entry> read(Path file) {
        if (!Files.exists(file)) {
            return List.of();
        }
        try {
            String text = Files.readString(file, StandardCharsets.UTF_8);
            int end = text.lastIndexOf('\n');
            if (end < 0) {
                return List.of();
            }
            return text.substring(0, end).lines().map(l -> l.split(" "))
                    .map(f -> new Entry(f[0], Integer.parseInt(f[1]), Long.parseLong(f[2]), f[3], f[4])).toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
