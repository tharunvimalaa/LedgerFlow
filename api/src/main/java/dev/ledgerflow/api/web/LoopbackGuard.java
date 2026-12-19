package dev.ledgerflow.api.web;

import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * The API has no authentication, so it must never listen beyond the loopback interface
 * (ADR-0003, ADR-0009). Startup is refused unless {@code server.address} is set and every
 * address it names is a loopback address. An unset address would bind all interfaces.
 * There is deliberately no switch to turn this off.
 */
public final class LoopbackGuard {

    private LoopbackGuard() {
    }

    public static void requireLoopback(String serverAddress) {
        if (serverAddress == null || serverAddress.isBlank()) {
            throw new IllegalStateException("server.address must be set to a loopback address (for example"
                    + " 127.0.0.1); unset, the unauthenticated API would listen on every interface");
        }
        InetAddress[] resolved;
        try {
            resolved = InetAddress.getAllByName(serverAddress.trim());
        } catch (UnknownHostException e) {
            throw new IllegalStateException("server.address '" + serverAddress + "' does not resolve", e);
        }
        for (InetAddress address : resolved) {
            if (!address.isLoopbackAddress()) {
                throw new IllegalStateException("server.address '" + serverAddress + "' is not a loopback address;"
                        + " the unauthenticated API may only listen on loopback");
            }
        }
    }
}
