package dev.ledgerflow.worker.crash;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/**
 * A deterministic crash window for Stage 2F (ADR-0021), used inside a test-only child process. The first thread that
 * {@link #arrive arrives} writes one line of evidence ({@code key=value} pairs) to the barrier file, atomically (a
 * temporary file renamed into place, so the test never reads a partial line), and then parks for ever. Every later
 * arrival parks too. The process therefore stops exactly at the hooked point and stays there until the test kills it
 * with SIGKILL: the test does not guess a moment with a sleep, it waits for the file.
 *
 * <p>Test sources only: it is never part of the packaged worker, and no production code path can reach it.
 */
public final class CrashBarrier {

    private final Path file;
    private final AtomicBoolean reached = new AtomicBoolean();

    private CrashBarrier(Path file) {
        this.file = file;
    }

    public static CrashBarrier at(Path file) {
        return new CrashBarrier(file);
    }

    /** Writes the evidence (first arrival only) and never returns. */
    public void arrive(String evidence) {
        if (reached.compareAndSet(false, true)) {
            write(evidence);
        }
        while (true) {                                // parked until SIGKILL; an interrupt does not release it
            LockSupport.park(this);
        }
    }

    /**
     * A releasable variant: the first arrival writes the evidence, and every arrival then waits until the test creates
     * {@code release}, and returns. Used to hold one record in flight across a broker restart (S5), not to crash.
     */
    public void arriveAndAwaitRelease(String evidence, Path release) {
        if (reached.compareAndSet(false, true)) {
            write(evidence);
        }
        while (!Files.exists(release)) {
            LockSupport.parkNanos(this, 50_000_000L);     // the child polls a file; the test never sleeps on a guess
        }
    }

    private void write(String evidence) {
        try {
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            Files.writeString(tmp, evidence + "\n", StandardCharsets.UTF_8);
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        System.out.println("CRASH BARRIER reached: " + evidence);
        System.out.flush();
    }

    /** Parses a barrier line written by {@link #arrive}: space-separated {@code key=value} pairs. */
    public static Map<String, String> parse(String line) {
        Map<String, String> out = new LinkedHashMap<>();
        for (String part : line.strip().split(" ")) {
            int eq = part.indexOf('=');
            if (eq > 0) {
                out.put(part.substring(0, eq), part.substring(eq + 1));
            }
        }
        return out;
    }
}
