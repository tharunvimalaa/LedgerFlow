package dev.ledgerflow.worker.ops;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Liveness and readiness of one worker process (Stage 3D.0, ADR-0027).
 *
 * <p><b>Liveness</b> answers "should this process be restarted?": it is true while every work loop is still making
 * progress. A loop proves progress by calling {@link Loop#beat()} each time round, <em>including an idle round</em>:
 * an idle worker polls, sleeps and beats, so idleness is never unhealthy. A loop that has not beaten for longer than
 * its allowed silence (its longest legitimate sleep plus a grace period) is hung, and a thread that has ended is dead;
 * both fail liveness. <b>Dependencies are deliberately not part of liveness</b>: a database or broker outage is not
 * cured by restarting the worker (every replica would restart at once, reconnect into the same outage and, when it
 * ended, stampede). During an outage the loops keep cycling through their own bounded backoff, so liveness stays up.
 *
 * <p><b>Readiness</b> answers "can this process do useful work right now?": it is live, has finished starting, is not
 * stopping, and EVERY dependency has a recent successful observation. A dependency that has never been observed
 * ({@code UNKNOWN}, as at start-up before the first probe returns), whose last observation is a failure ({@code
 * DOWN}), or whose last success is older than its freshness limit ({@code STALE}: the probe is hung or has stopped)
 * makes the process not ready: with no recent evidence that it can reach what it needs, it must not say it can.
 * The limit is bounded (a few probe intervals), so a single slow probe does not flap readiness, and a hung probe does
 * not leave it ready for ever. Readiness is information for operators and for deciding when to send work; nothing in this project restarts a container because
 * it is unready.
 *
 * <p>Each replica has its own instance: the replicas of a worker are independent processes, so one unready replica
 * says nothing about its siblings, and a scrape of each replica is how a missing one is noticed.
 */
public final class OpsHealth {

    /** A work loop's progress marker. */
    public static final class Loop {
        private final String name;
        private final Duration maxSilence;
        private final AtomicLong lastBeatNanos = new AtomicLong(System.nanoTime());

        private Loop(String name, Duration maxSilence) {
            this.name = name;
            this.maxSilence = maxSilence;
        }

        /** The loop went round once (also when it had nothing to do). */
        public void beat() {
            lastBeatNanos.set(System.nanoTime());
        }

        public String name() {
            return name;
        }

        public Duration maxSilence() {
            return maxSilence;
        }

        public Duration silence() {
            return Duration.ofNanos(Math.max(0, System.nanoTime() - lastBeatNanos.get()));
        }

        boolean fresh() {
            return silence().compareTo(maxSilence) <= 0;
        }
    }

    public enum State { UP, DOWN, UNKNOWN, STALE }

    /** The latest observation of something this process depends on (PostgreSQL, Kafka). */
    public static final class Dependency {
        private final String name;
        private final Duration maxAge;
        private final AtomicReference<State> state = new AtomicReference<>(State.UNKNOWN);
        private final AtomicLong lastSuccessNanos = new AtomicLong(Long.MIN_VALUE);
        private volatile String failure = "";

        private Dependency(String name, Duration maxAge) {
            this.name = name;
            this.maxAge = maxAge;
        }

        public Duration maxAge() {
            return maxAge;
        }

        public String name() {
            return name;
        }

        public void up() {
            lastSuccessNanos.set(System.nanoTime());
            failure = "";
            state.set(State.UP);
        }

        /** @param category a short, fixed word (for example {@code timeout}); never an exception message */
        public void down(String category) {
            failure = category;
            state.set(State.DOWN);
        }

        /** The latest observation as recorded: UP, DOWN or (never observed) UNKNOWN. May be old: see {@link #effective()}. */
        public State state() {
            return state.get();
        }

        /**
         * What readiness and the {@code dependency_up} gauge use: DOWN if the latest probe failed; UP only if it
         * succeeded within {@link #maxAge()}; STALE if it succeeded but longer ago; UNKNOWN if never observed.
         */
        public State effective() {
            State s = state.get();
            if (s == State.UP) {
                long t = lastSuccessNanos.get();
                boolean fresh = t != Long.MIN_VALUE && System.nanoTime() - t <= maxAge.toNanos();
                return fresh ? State.UP : State.STALE;
            }
            return s;
        }

        /** Seconds since the last successful observation; NaN if there never was one. */
        public double lastSuccessAgeSeconds() {
            long t = lastSuccessNanos.get();
            return t == Long.MIN_VALUE ? Double.NaN : Math.max(0, System.nanoTime() - t) / 1e9;
        }

        public String failure() {
            return failure;
        }
    }

    /** One line of a report. {@code detail} is a fixed vocabulary, never an exception message. */
    public record Item(String name, State state, String detail) {
    }

    public record Report(boolean ok, List<Item> items) {
        /** Compact JSON; every string is a controlled name, escaped anyway. */
        public String toJson() {
            StringBuilder out = new StringBuilder("{\"status\":\"").append(ok ? "UP" : "DOWN").append("\",\"checks\":[");
            for (int i = 0; i < items.size(); i++) {
                Item it = items.get(i);
                if (i > 0) {
                    out.append(',');
                }
                out.append("{\"name\":").append(quote(it.name())).append(",\"status\":\"")
                        .append(it.state().name()).append("\",\"detail\":").append(quote(it.detail())).append('}');
            }
            return out.append("]}").toString();
        }

        private static String quote(String s) {
            StringBuilder q = new StringBuilder("\"");
            for (char c : s.toCharArray()) {
                if (c == '"' || c == '\\') {
                    q.append('\\').append(c);
                } else if (c < 0x20) {
                    q.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                } else {
                    q.append(c);
                }
            }
            return q.append('"').toString();
        }
    }

    private record Alive(String name, BooleanSupplier alive) {
    }

    private final List<Loop> loops = new CopyOnWriteArrayList<>();
    private final List<Alive> threads = new CopyOnWriteArrayList<>();
    private final List<Dependency> dependencies = new CopyOnWriteArrayList<>();
    private volatile boolean started;
    private volatile boolean stopping;

    /** Registers a loop; it counts as having beaten now. */
    public Loop loop(String name, Duration maxSilence) {
        Loop l = new Loop(name, maxSilence);
        loops.add(l);
        return l;
    }

    /** Registers a thread whose death means the process cannot work (checked by liveness). */
    public void thread(String name, BooleanSupplier alive) {
        threads.add(new Alive(name, alive));
    }

    /**
     * @param maxAge how old a successful observation may be and still count as UP (a few probe intervals)
     */
    public Dependency dependency(String name, Duration maxAge) {
        if (maxAge.isNegative() || maxAge.isZero() || maxAge.compareTo(Duration.ofHours(1)) > 0) {
            throw new IllegalArgumentException("maxAge must be between 0 and 1 hour");
        }
        Dependency d = new Dependency(name, maxAge);
        dependencies.add(d);
        return d;
    }

    public List<Loop> loops() {
        return List.copyOf(loops);
    }

    public List<Dependency> dependencies() {
        return List.copyOf(dependencies);
    }

    /** Start-up finished: the process begins to count as ready. */
    public void started() {
        started = true;
    }

    /** Shutdown was requested: not ready any more, still live until the process exits. */
    public void stopping() {
        stopping = true;
    }

    public Report live() {
        List<Item> items = new ArrayList<>();
        boolean ok = true;
        for (Loop l : loops) {
            boolean fresh = l.fresh();
            ok &= fresh;
            items.add(new Item("loop:" + l.name(), fresh ? State.UP : State.DOWN,
                    fresh ? "progressing" : "no progress for " + l.silence().toSeconds() + " s (limit "
                            + l.maxSilence().toSeconds() + " s)"));
        }
        for (Alive t : threads) {
            boolean alive = t.alive().getAsBoolean();
            ok &= alive;
            items.add(new Item("thread:" + t.name(), alive ? State.UP : State.DOWN, alive ? "running" : "ended"));
        }
        return new Report(ok, items);
    }

    public Report ready() {
        Report live = live();
        List<Item> items = new ArrayList<>(live.items());
        boolean ok = live.ok();
        items.add(new Item("starting", started ? State.UP : State.DOWN, started ? "finished" : "not finished"));
        ok &= started;
        items.add(new Item("stopping", stopping ? State.DOWN : State.UP, stopping ? "shutdown requested" : "no"));
        ok &= !stopping;
        for (Dependency d : dependencies) {
            State s = d.effective();
            ok &= s == State.UP;
            items.add(new Item("dependency:" + d.name(), s, switch (s) {
                case DOWN -> d.failure();
                case UP -> "reachable";
                case UNKNOWN -> "not observed yet";
                case STALE -> "no successful observation for " + (long) d.lastSuccessAgeSeconds() + " s (limit "
                        + d.maxAge().toSeconds() + " s)";
            }));
        }
        return new Report(ok, items);
    }
}
