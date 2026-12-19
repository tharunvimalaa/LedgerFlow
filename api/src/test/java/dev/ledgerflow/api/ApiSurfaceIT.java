package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.ledgerflow.api.demo.DemoTenantSeeder;
import dev.ledgerflow.domain.common.TenantId;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.yaml.snakeyaml.Yaml;

/** The API as a whole: its documented surface, routing errors, body limits and network exposure. */
class ApiSurfaceIT extends ApiTestSupport {

    @Autowired
    @Qualifier("requestMappingHandlerMapping")
    RequestMappingHandlerMapping mappings;

    @Autowired
    Environment environment;

    @Autowired
    ApplicationContext context;

    @Test
    void nothingIsSeededUnlessAskedFor() {
        assertThat(context.getBeansOfType(DemoTenantSeeder.class)).isEmpty();
        assertThat(RUNTIME.sql("SELECT count(*) FROM tenants WHERE id LIKE 'demo%'").query(Long.class).single()).isZero();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> openApi() throws IOException {
        Path file = Path.of(System.getProperty("user.dir")).resolve("../docs/api/openapi.yaml").normalize();
        return (Map<String, Object>) new Yaml().load(Files.readString(file));
    }

    @Test
    @SuppressWarnings("unchecked")
    void theOpenApiDocumentDescribesExactlyTheImplementedEndpoints() throws IOException {
        Map<String, Object> doc = openApi();
        assertThat(doc.get("openapi")).isEqualTo("3.1.0");
        Set<String> documented = new TreeSet<>();
        Map<String, Object> paths = (Map<String, Object>) doc.get("paths");
        paths.forEach((path, item) -> ((Map<String, Object>) item).forEach((method, operation) -> {
            documented.add(method.toUpperCase() + " " + path);
            Map<String, Object> op = (Map<String, Object>) operation;
            List<Map<String, Object>> params = (List<Map<String, Object>>) op.get("parameters");
            assertThat(params).as("%s %s declares the tenant header", method, path)
                    .contains(Map.of("$ref", "#/components/parameters/Tenant"));
            Map<String, Object> responses = (Map<String, Object>) op.get("responses");
            assertThat(responses.keySet()).as("%s %s responses", method, path).contains("400", "500", "503");
        }));

        Set<String> implemented = new TreeSet<>();
        mappings.getHandlerMethods().keySet().forEach(info -> info.getPatternValues().stream()
                .filter(p -> p.startsWith("/v1/"))
                .forEach(p -> info.getMethodsCondition().getMethods()
                        .forEach(m -> implemented.add(m.name() + " " + p))));
        assertThat(implemented).isNotEmpty().isEqualTo(documented);
    }

    @Test
    void unknownRoutesAndMethodsAreStructuredProblems() {
        TenantId t = tenant();
        Response unknown = get("/v1/nothing-here", t);
        assertThat(unknown.status()).isEqualTo(404);
        assertThat(unknown.contentType()).startsWith("application/problem+json");
        assertThat(unknown.json().get("code").asString()).isEqualTo("NOT_FOUND");

        Response delete = send(request("/v1/invoices", t).DELETE().build());
        assertThat(delete.status()).isEqualTo(405);
        assertThat(delete.json().get("code").asString()).isEqualTo("METHOD_NOT_ALLOWED");
        assertThat(delete.header("Allow")).contains("GET").contains("POST");

        Response putEvent = send(request("/v1/payment-events/" + java.util.UUID.randomUUID(), t)
                .PUT(HttpRequest.BodyPublishers.ofString("{}")).build());
        assertThat(putEvent.status()).isEqualTo(405);

        Response xml = send(request("/v1/invoices", t).header("Accept", "application/xml").GET().build());
        assertThat(xml.status()).isEqualTo(406);
    }

    @Test
    void oversizedBodiesAreRefusedWhetherDeclaredOrChunked() {
        TenantId t = tenant();
        String padding = "x".repeat(20_000);
        String big = invoice("inv-1", 100).replace("{", "{\"padding\":\"" + padding + "\",");

        Response declared = post("/v1/invoices", t, big);
        assertThat(declared.status()).isEqualTo(413);
        assertThat(declared.json().get("code").asString()).isEqualTo("PAYLOAD_TOO_LARGE");

        // No Content-Length: the body is counted while it is read.
        Response chunked = send(request("/v1/payment-events", t).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofInputStream(() -> (InputStream) new ByteArrayInputStream(
                        payment("evt-1", "pay-1", null, 100).replace("{", "{\"padding\":\"" + padding + "\",")
                                .getBytes(java.nio.charset.StandardCharsets.UTF_8))))
                .build());
        assertThat(chunked.status()).isEqualTo(413);
        assertThat(chunked.json().get("code").asString()).isEqualTo("PAYLOAD_TOO_LARGE");
        assertThat(count("invoices", t)).isZero();
        assertThat(count("payment_ingest", t)).isZero();
    }

    @Test
    void theServerListensOnLoopbackOnly() throws IOException {
        assertThat(environment.getProperty("server.address")).isEqualTo("127.0.0.1");
        assertThat(get("/actuator/health", null).status()).isEqualTo(200);

        Optional<InetAddress> external = Collections.list(NetworkInterface.getNetworkInterfaces()).stream()
                .filter(nic -> {
                    try {
                        return nic.isUp() && !nic.isLoopback();
                    } catch (IOException e) {
                        return false;
                    }
                })
                .flatMap(nic -> Collections.list(nic.getInetAddresses()).stream())
                .filter(a -> a instanceof Inet4Address && !a.isLoopbackAddress() && !a.isLinkLocalAddress())
                .findFirst();
        assumeTrue(external.isPresent(), "no non-loopback IPv4 address on this host");
        try (Socket socket = new Socket()) {
            boolean connected;
            try {
                socket.connect(new InetSocketAddress(external.get(), port), 2_000);
                connected = true;
            } catch (IOException refused) {
                connected = false;
            }
            assertThat(connected).as("API reachable on %s", external.get()).isFalse();
        }
    }
}
