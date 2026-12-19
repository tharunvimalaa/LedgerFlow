package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BoundedProcessTest {

    @TempDir
    Path temp;

    private static void requireUnixTools() {
        assumeTrue(!System.getProperty("os.name").toLowerCase().contains("win"), "needs sh and sleep");
    }

    @Test
    void aProcessThatFinishesReturnsItsExitCodeAndOutput() throws Exception {
        requireUnixTools();
        BoundedProcess.Result r = BoundedProcess.run(temp, List.of("sh", "-c", "echo hello; exit 3"),
                Duration.ofSeconds(30), temp.resolve("out.txt"));
        assertThat(r.timedOut()).isFalse();
        assertThat(r.exitCode()).isEqualTo(3);
        assertThat(r.output()).isEqualTo("hello\n");
    }

    @Test
    void aHungProcessIsKilledWithinItsBoundEvenWhileItKeepsTheOutputOpen() throws Exception {
        requireUnixTools();
        // A shell that starts a child and then hangs, holding stdout open the whole time: reading its output
        // to the end (the previous implementation) would block for 60 s. The bound here is 1 s.
        BoundedProcess.Result r = BoundedProcess.run(temp, List.of("sh", "-c", "echo started; sleep 60; echo late"),
                Duration.ofSeconds(1), temp.resolve("hung.txt"));
        assertThat(r.timedOut()).isTrue();
        assertThat(r.elapsed()).as("returned long before the process would have ended").isLessThan(Duration.ofSeconds(15));
        assertThat(r.output()).contains("started").doesNotContain("late");
        assertThat(ProcessHandle.of(r.pid()).map(ProcessHandle::isAlive).orElse(false)).as("process is gone").isFalse();
    }

    @Test
    void descendantsOfAHungProcessAreKilledToo() throws Exception {
        requireUnixTools();
        Path pidFile = temp.resolve("child.pid");
        BoundedProcess.Result r = BoundedProcess.run(temp,
                List.of("sh", "-c", "sleep 60 & echo $! > " + pidFile + "; wait"), Duration.ofSeconds(2),
                temp.resolve("tree.txt"));
        assertThat(r.timedOut()).isTrue();
        long childPid = Long.parseLong(java.nio.file.Files.readString(pidFile).trim());
        // The kill is asynchronous: poll for the grandchild's exit, bounded, instead of guessing a fixed pause.
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (ProcessHandle.of(childPid).map(ProcessHandle::isAlive).orElse(false) && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertThat(ProcessHandle.of(childPid).map(ProcessHandle::isAlive).orElse(false)).as("grandchild is gone").isFalse();
    }
}
