package dev.ledgerflow.api;

import dev.ledgerflow.testsupport.DisposableDatabases;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One relay, worker or sweeper started from the packaged worker jar as a separate operating-system process, exactly
 * as docs/runbooks describe (Spring Boot's PropertiesLauncher with {@code loader.main}). Stage 2C.1's end-to-end test
 * uses it to stop processes politely (SIGTERM) or kill them (SIGKILL) while the API keeps running.
 *
 * <p>The child gets no inherited {@code LEDGERFLOW_*} variable: everything it uses is given explicitly, and its
 * database URL must name a registered disposable database ({@code DisposableDatabases}), checked before it starts. Output goes to a file, never a
 * pipe, so a chatty or hung child cannot block the test.
 */
final class ServiceProcess implements AutoCloseable {

    static final Path WORKER_JAR = Path.of(System.getProperty("user.dir"))
            .resolve("../worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar").normalize();

    static final String RELAY = "dev.ledgerflow.worker.outbox.OutboxRelayMain";
    static final String WORKER = "dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain";
    static final String SWEEPER = "dev.ledgerflow.worker.sweeper.RecoverySweeperMain";

    private final String name;
    private final Process process;
    private final Path log;

    private ServiceProcess(String name, Process process, Path log) {
        this.name = name;
        this.process = process;
        this.log = log;
    }

    static ServiceProcess start(String name, String mainClass, Map<String, String> env, Path logDir) throws IOException {
        if (!Files.isRegularFile(WORKER_JAR)) {
            // Never a skip: a silently skipped end-to-end test would look like a pass.
            throw new AssertionError("the worker jar " + WORKER_JAR + " does not exist; build it first (./mvnw verify "
                    + "builds the worker module before the api module)");
        }
        // Fail closed before the child exists: only a registered disposable database (DisposableDatabases).
        DisposableDatabases.requireDisposable("subprocess " + name + " LEDGERFLOW_DB_URL", env.get("LEDGERFLOW_DB_URL"));
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        ProcessBuilder pb = new ProcessBuilder(List.of(java.toString(), "-Xmx256m", "-cp", WORKER_JAR.toString(),
                "-Dloader.main=" + mainClass, "org.springframework.boot.loader.launch.PropertiesLauncher"));
        pb.environment().keySet().removeIf(k -> k.startsWith("LEDGERFLOW_"));
        pb.environment().putAll(env);
        Path out = logDir.resolve(name + ".log");
        pb.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(out.toFile()));
        return new ServiceProcess(name, pb.start(), out);
    }

    String name() {
        return name;
    }

    long pid() {
        return process.pid();
    }

    boolean isAlive() {
        return process.isAlive();
    }

    /** The exit code if the process has ended, else null. */
    Integer exitCode() {
        return process.isAlive() ? null : process.exitValue();
    }

    /** SIGTERM, then a bounded wait; returns the exit code, or fails (after killing it) if it did not stop. */
    int stop(Duration max) throws InterruptedException {
        process.destroy();
        if (!process.waitFor(max.toNanos(), TimeUnit.NANOSECONDS)) {
            kill();
            throw new AssertionError(name + " did not stop within " + max + " after SIGTERM\n" + tail());
        }
        return process.exitValue();
    }

    /** SIGKILL: no shutdown hook, no cleanup, leases and group membership left behind. */
    void kill() throws InterruptedException {
        process.destroyForcibly();
        process.waitFor(30, TimeUnit.SECONDS);
    }

    /** Waits for the process to end on its own. */
    boolean awaitExit(Duration max) throws InterruptedException {
        return process.waitFor(max.toNanos(), TimeUnit.NANOSECONDS);
    }

    String output() {
        try {
            return Files.readString(log, StandardCharsets.UTF_8);
        } catch (IOException e) {
            return "<" + log + " unreadable: " + e.getMessage() + ">";
        }
    }

    String tail() {
        List<String> lines = output().lines().toList();
        return "---- " + name + " (pid " + process.pid() + (process.isAlive() ? ", running" : ", exit " + process.exitValue())
                + ") last lines ----\n" + String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
    }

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
