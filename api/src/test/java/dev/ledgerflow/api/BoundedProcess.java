package dev.ledgerflow.api;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runs an external command with a hard time bound.
 *
 * <p>Output goes to a file, never through a pipe the test thread reads to the end: reading a pipe to EOF
 * blocks for as long as the process lives, so a hung process would hold the test forever and the wait
 * timeout would never be reached. Here the wait is the only blocking call. On expiry the process and all
 * of its descendants are killed and the call returns {@code timedOut = true}.
 */
final class BoundedProcess {

    record Result(boolean timedOut, int exitCode, String output, long pid, Duration elapsed) {
    }

    private BoundedProcess() {
    }

    static Result run(Path workDir, List<String> command, Duration timeout, Path outputFile)
            throws IOException, InterruptedException {
        long started = System.nanoTime();
        Process process = new ProcessBuilder(command).directory(workDir.toFile()).redirectErrorStream(true)
                .redirectOutput(outputFile.toFile()).start();
        boolean finished = process.waitFor(timeout.toNanos(), TimeUnit.NANOSECONDS);
        if (!finished) {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly();
            process.waitFor(10, TimeUnit.SECONDS);
        }
        String output = Files.readString(outputFile, StandardCharsets.UTF_8);
        return new Result(!finished, finished ? process.exitValue() : -1, output, process.pid(),
                Duration.ofNanos(System.nanoTime() - started));
    }
}
