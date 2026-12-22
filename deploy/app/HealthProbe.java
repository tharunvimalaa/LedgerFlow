import java.net.HttpURLConnection;
import java.net.URI;

/**
 * Container healthcheck for the API (Stage 3A, ADR-0024): exits 0 only if GET on the given loopback URL answers 200
 * within two seconds. Compiled into the image so the runtime image needs no curl or shell tools.
 */
public final class HealthProbe {
    public static void main(String[] args) {
        try {
            HttpURLConnection c = (HttpURLConnection) URI.create(args[0]).toURL().openConnection();
            c.setConnectTimeout(2000);
            c.setReadTimeout(2000);
            int status = c.getResponseCode();
            System.exit(status == 200 ? 0 : 1);
        } catch (Exception e) {
            System.exit(1);
        }
    }
}
