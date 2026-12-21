package dev.ledgerflow.worker.crash;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.testsupport.DisposableDatabases;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One relay, reconciliation worker or recovery worker as an independent operating-system process (Stage 2F,
 * ADR-0021): its own JVM, started with this test JVM's class path (the worker module's classes, its dependencies and
 * the test-only crash entry points) and the production logging configuration. The child gets no inherited
 * {@code LEDGERFLOW_*} variable; its database URL must name a registered disposable database
 * ({@link DisposableDatabases}), checked before it starts. Output goes to a file, never a pipe.
 *
 * <p>{@link #kill()} sends SIGKILL (no shutdown hook, no cleanup: leases, group membership and uncommitted offsets are
 * left behind) and then <em>confirms</em> the termination: the process ended within a bound, its exit status is
 * 128 + 9, and the operating system no longer knows a live process with its pid.
 */
public final class ChildProcess implements AutoCloseable {

    /** Proof that a child was killed, for the evidence lines. */
    public record Termination(String name, long pid, int exitCode, long millisToExit) {
        @Override
        public String toString() {
            return name + " pid=" + pid + " exit=" + exitCode + " (SIGKILL) confirmed_dead_after_ms=" + millisToExit;
        }
    }

    public static final String RELAY = "dev.ledgerflow.worker.outbox.OutboxRelayMain";
    public static final String WORKER = "dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain";
    public static final String RECOVERY = "dev.ledgerflow.worker.recovery.RecoveryWorkerMain";
    public static final String CRASH_RELAY = "dev.ledgerflow.worker.outbox.CrashRelayMain";
    public static final String CRASH_WORKER = "dev.ledgerflow.worker.reconciliation.CrashWorkerMain";
    public static final String CRASH_RECOVERY = "dev.ledgerflow.worker.recovery.CrashRecoveryWorkerMain";

    private static final int SIGKILL_EXIT = 128 + 9;

    private final String name;
    private final Process process;
    private final Path log;

    private ChildProcess(String name, Process process, Path log) {
        this.name = name;
        this.process = process;
        this.log = log;
    }

    public static ChildProcess start(String name, String mainClass, List<String> args, Map<String, String> env,
                                     Path dir) throws IOException {
        DisposableDatabases.requireDisposable("subprocess " + name + " LEDGERFLOW_DB_URL", env.get("LEDGERFLOW_DB_URL"));
        Path logback = Path.of(System.getProperty("user.dir"), "target", "classes", "logback.xml");
        if (!Files.isRegularFile(logback)) {
            throw new AssertionError("the worker's production logging configuration " + logback + " does not exist");
        }
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-Dlogback.configurationFile=" + logback, "-cp", System.getProperty("java.class.path"),
                mainClass));
        command.addAll(args);
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.environment().keySet().removeIf(k -> k.startsWith("LEDGERFLOW_"));
        pb.environment().putAll(env);
        Path out = dir.resolve(name + ".log");
        pb.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(out.toFile()));
        return new ChildProcess(name, pb.start(), out);
    }

    public String name() {
        return name;
    }

    public long pid() {
        return process.pid();
    }

    public boolean isAlive() {
        return process.isAlive();
    }

    /** SIGKILL, then proof of termination (bounded). */
    public Termination kill() throws InterruptedException {
        long pid = process.pid();
        assertThat(process.isAlive()).as("%s is alive when it is killed%n%s", name, tail()).isTrue();
        long t0 = System.nanoTime();
        process.destroyForcibly();
        assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("%s ended within 30 s of SIGKILL", name).isTrue();
        long ms = (System.nanoTime() - t0) / 1_000_000;
        assertThat(process.exitValue()).as("%s exit status after SIGKILL", name).isEqualTo(SIGKILL_EXIT);
        assertThat(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false))
                .as("the operating system has no live process %d", pid).isFalse();
        return new Termination(name, pid, process.exitValue(), ms);
    }

    /** SIGTERM and a bounded wait; returns the exit code (0 or 143 for an orderly stop). Kills it on timeout. */
    public int stop(Duration max) throws InterruptedException {
        process.destroy();
        if (!process.waitFor(max.toNanos(), TimeUnit.NANOSECONDS)) {
            process.destroyForcibly();
            process.waitFor(30, TimeUnit.SECONDS);
            throw new AssertionError(name + " did not stop within " + max + " after SIGTERM\n" + tail());
        }
        return process.exitValue();
    }

    public String output() {
        try {
            return Files.readString(log, StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "<" + log + " unreadable: " + e.getMessage() + ">";
        }
    }

    public String tail() {
        List<String> lines = output().lines().toList();
        return "---- " + name + " (pid " + process.pid() + (process.isAlive() ? ", running" : ", exit "
                + process.exitValue()) + ") last lines ----\n"
                + String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
    }

    /** Cleanup: whatever is still running is killed, and the call waits (bounded) until it has ended. */
    @Override
    public void close() {
        if (process.isAlive()) {
            process.destroyForcibly();
            try {
                process.waitFor(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
