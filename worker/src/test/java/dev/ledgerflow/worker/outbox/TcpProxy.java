package dev.ledgerflow.worker.outbox;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A loopback TCP proxy in front of the test PostgreSQL, for deterministic database faults without touching the
 * container: {@link #freeze()} stops forwarding without closing anything (a database that stops answering),
 * {@link #cut()} closes every open connection (a lost connection), {@link #outage()} closes them and refuses new ones
 * until {@link #restore()} (the database is unreachable). Test-only.
 */
public final class TcpProxy implements AutoCloseable {

    private final ServerSocket server;
    private final String targetHost;
    private final int targetPort;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final Object gate = new Object();
    private volatile boolean frozen;
    private volatile boolean refusing;
    private final AtomicLong refused = new AtomicLong();
    private volatile boolean closed;
    private final AtomicLong heldWhileFrozen = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();

    public TcpProxy(String targetHost, int targetPort) throws IOException {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread.ofPlatform().daemon().name("tcp-proxy-accept").start(this::acceptLoop);
    }

    public int port() {
        return server.getLocalPort();
    }

    /** Stops forwarding; bytes received meanwhile are held (and counted), connections stay open. */
    public void freeze() {
        frozen = true;
    }

    public void thaw() {
        synchronized (gate) {
            frozen = false;
            gate.notifyAll();
        }
    }

    /** Bytes that arrived while frozen: a client is waiting for an answer that will not come. */
    public long heldWhileFrozen() {
        return heldWhileFrozen.get();
    }

    long accepted() {
        return accepted.get();
    }

    /**
     * A connectivity outage (Stage 2F): from now on a new connection is closed as soon as it is accepted, and every
     * open connection is closed. Returns how many sockets were closed.
     */
    public int outage() {
        refusing = true;
        return cut();
    }

    /** Ends an {@link #outage()}: new connections are forwarded again. */
    public void restore() {
        refusing = false;
    }

    /** Connections refused during an outage: a client tried to reach the database while it was unreachable. */
    public long refused() {
        return refused.get();
    }

    /** Closes every open connection, both sides. New connections are still accepted. */
    int cut() {
        int n = 0;
        for (Socket s : sockets) {
            closeQuietly(s);
            n++;
        }
        sockets.clear();
        return n;
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket client = server.accept();
                accepted.incrementAndGet();
                if (refusing) {
                    refused.incrementAndGet();
                    closeQuietly(client);
                    continue;
                }
                Socket upstream = new Socket(targetHost, targetPort);
                sockets.add(client);
                sockets.add(upstream);
                if (refusing) {                       // an outage began while this one was being connected
                    refused.incrementAndGet();
                    closeQuietly(client);
                    closeQuietly(upstream);
                    sockets.remove(client);
                    sockets.remove(upstream);
                    continue;
                }
                Thread.ofPlatform().daemon().name("tcp-proxy-up").start(() -> pump(client, upstream));
                Thread.ofPlatform().daemon().name("tcp-proxy-down").start(() -> pump(upstream, client));
            } catch (IOException e) {
                if (!closed) {
                    continue;
                }
                return;
            }
        }
    }

    private void pump(Socket from, Socket to) {
        byte[] buffer = new byte[16 * 1024];
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                synchronized (gate) {
                    if (frozen) {
                        heldWhileFrozen.addAndGet(n);
                    }
                    while (frozen && !closed) {
                        gate.wait();
                    }
                }
                out.write(buffer, 0, n);
                out.flush();
            }
        } catch (IOException | InterruptedException e) {
            // connection closed or cut
        } finally {
            closeQuietly(from);
            closeQuietly(to);
            sockets.remove(from);
            sockets.remove(to);
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    @Override
    public void close() {
        closed = true;
        thaw();
        closeQuietly(server);
        cut();
    }

    private static void closeQuietly(ServerSocket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }
}
