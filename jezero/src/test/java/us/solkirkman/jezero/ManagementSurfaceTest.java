/*
 * MIT License
 *
 * Copyright (c) 2026 Robyn Kirkman
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package us.solkirkman.jezero;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.OAuthTest.*;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.auth.HttpAuthorization;
import us.solkirkman.jezero.bulk.SemanticMaintenance;
import us.solkirkman.jezero.bulk.SourceMetadata;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.DatabaseReset;
import us.solkirkman.jezero.management.PrincipalEquivalence;

import java.net.URI;
import java.net.http.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

class ManagementSurfaceTest {
    static final String RAW = "/management/mcp";
    static final String ROOT_RESOURCE = "https://graph.example.test" + RAW;
    static final String INIT =
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"split-test\",\"version\":\"1\"}}}";
    static final String LIST = "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}";

    @Test
    void semanticMaintenanceUsesItsOwnCatalogAndExactNamespace() throws Exception {
        var config = settings();
        config.setProperty("namespace.primary-prefix", "puppis_");
        config.setProperty("oauth.allowed-subjects", config.getProperty("oauth.allowed-subjects") + ",provider|puppis");
        config.setProperty("oauth.semantic-maintenance-subjects", "provider|puppis");
        config.setProperty("oauth.semantic-maintenance-namespace", "puppis_");
        var backend = new JezeroServerTest.FakeBackend() {
            @Override public Map<String, Object> semanticMaintenanceOperation(
                    String name, Map<String, Object> request, String principal, String grantedNamespace) {
                return Map.of("status", "complete", "namespace", grantedNamespace, "tool", name);
            }
        };
        try (var server = JezeroServer.start(config, backend, System.out, auth(config));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String maintenance = token("provider|puppis", true);
            String ordinary = token("provider|puppis", false);
            String rs = session(http, base, RAW, maintenance);
            String os = session(http, base, "/mcp", ordinary);
            String catalog = request(http, base, RAW, rs, maintenance, LIST).body();
            for (String name : SemanticMaintenance.TOOLS) assertTrue(catalog.contains(name), catalog);
            assertFalse(catalog.contains("execute_gremlin"));
            assertFalse(catalog.contains(DatabaseReset.RESET));
            for (String name : List.of(SemanticMaintenance.LIST, SourceMetadata.LIST_ROOTS)) {
                assertFalse(request(http, base, "/mcp", os, ordinary, LIST).body().contains(name));
                assertTrue(request(http, base, RAW, rs, maintenance, invoke(name,
                        Map.of("request", Map.of()))).body().contains("puppis_"));
                assertTrue(request(http, base, RAW, rs, maintenance, invoke(name,
                        Map.of("request", Map.of("namespace", "sol_n2_")))).body().contains("outside the semantic maintenance grant"));
            }
            assertTrue(request(http, base, RAW, rs, maintenance, call).body().contains("Tool unavailable"));
            assertEquals(401, request(http, base, RAW, null, ordinary, INIT).statusCode());
            for (String name : List.of(DatabaseReset.INSPECT, DatabaseReset.RESET, DatabaseReset.STATUS))
                assertTrue(request(http, base, RAW, rs, maintenance, invoke(name, Map.of()))
                        .body().contains("Tool unavailable"));
        }
    }

    private static String invoke(String tool, Map<String, Object> args) {
        return Json.string(Map.of("jsonrpc", "2.0", "id", 9, "method", "tools/call",
                "params", Map.of("name", tool, "arguments", args)));
    }

    @Test
    void databaseResetIsRootOnlyAndPendingRejectsGraphWork(@TempDir Path directory) throws Exception {
        var script = directory.resolve("fixture.py");
        Files.writeString(script, """
                import json, sys
                args = json.load(sys.stdin)
                print(json.dumps({"status": "ready", "installation": sys.argv[2]}))
                """);
        var pending = directory.resolve("pending.json");
        var reset = new DatabaseReset(script, pending, "primary");
        var cfg = settings();
        cfg.setProperty("oauth.allowed-subjects", cfg.getProperty("oauth.allowed-subjects") + ",provider|puppis");
        var backend = new JezeroServerTest.FakeBackend();
        try (var server = JezeroServer.start(cfg, backend, System.out, auth(cfg), reset);
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String root = token("provider|owner", true);
            String ordinary = token("provider|owner", false);
            String os = session(http, base, "/mcp", ordinary);
            String rs = session(http, base, RAW, root);
            var rootCatalog = request(http, base, RAW, rs, root, LIST).body();
            var ordinaryCatalog = request(http, base, "/mcp", os, ordinary, LIST).body();
            for (String tool : List.of(DatabaseReset.INSPECT, DatabaseReset.RESET, DatabaseReset.STATUS)) {
                assertTrue(rootCatalog.contains(tool));
                assertFalse(ordinaryCatalog.contains(tool));
                Map<String, Object> arguments = switch (tool) {
                    case DatabaseReset.RESET -> Map.of("operation_id", "test-reset", "expect",
                            Map.of("installation", "primary", "build", "build", "generation", "generation"));
                    case DatabaseReset.STATUS -> Map.of("operation_id", "test-reset");
                    default -> Map.of();
                };
                var invoke = Json.string(Map.of("jsonrpc", "2.0", "id", 9, "method", "tools/call",
                        "params", Map.of("name", tool, "arguments", arguments)));
                assertTrue(request(http, base, "/mcp", os, ordinary, invoke).body().contains("Tool unavailable"));
                assertEquals(401, request(http, base, RAW, null, ordinary, invoke).statusCode());
                assertEquals(403, request(http, base, RAW, null, token("provider|manager", true), invoke).statusCode());
                assertEquals(403, request(http, base, RAW, null, token("provider|puppis", true), invoke).statusCode());
                assertTrue(request(http, base, RAW, rs, root, invoke).body().contains("installation"));
            }
            Files.writeString(pending, "{\"phase\":\"clearing\"}");
            assertTrue(request(http, base, RAW, rs, root, call).body().contains("RESET_IN_PROGRESS"));
            String lookup = Json.string(Map.of("jsonrpc", "2.0", "id", 10, "method", "tools/call",
                    "params", Map.of("name", "lookup_search_terms", "arguments", Map.of("request",
                            Map.of("terms", List.of(Map.of("ref", "r", "term", "bank", "language", "en")))))));
            assertTrue(request(http, base, "/mcp", os, ordinary, lookup).body().contains("RESET_IN_PROGRESS"));
            assertEquals(0, backend.calls.get());
        }
    }

    @BeforeAll
    static void prepareKeys() throws Exception {
        OAuthTest.keys();
    }

    static Properties settings() {
        var p = config();
        p.setProperty(
                "oauth.allowed-subjects", "provider|owner,provider|manager,provider|other-root");
        p.setProperty("oauth.management-subjects", "provider|owner,provider|manager");
        p.setProperty("oauth.root-subjects", "provider|owner,provider|other-root");
        return p;
    }

    static HttpAuthorization auth(Properties p) {
        return new HttpAuthorization(p, kid -> jwk(kid, key));
    }

    static String token(String subject, boolean raw) {
        return sign(
                claims().withSubject(subject)
                        .withAudience(raw ? ROOT_RESOURCE : RESOURCE)
                        .withClaim("scope", "graph:execute graph:manage offline_access"),
                key);
    }

    static HttpResponse<String> request(
            HttpClient http, String base, String path, String session, String token, String body)
            throws Exception {
        var r =
                HttpRequest.newBuilder(URI.create(base + path))
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json, text/event-stream");
        if (session != null)
            r.header("Mcp-Session-Id", session).header("MCP-Protocol-Version", "2025-06-18");
        if (token != null) r.header("Authorization", "Bearer " + token);
        return http.send(
                r.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    static String session(HttpClient h, String b, String path, String t) throws Exception {
        var r = request(h, b, path, null, t, INIT);
        assertEquals(200, r.statusCode(), r.body());
        String id = r.headers().firstValue("Mcp-Session-Id").orElseThrow();
        assertEquals(
                202,
                request(
                                h,
                                b,
                                path,
                                id,
                                t,
                                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}")
                        .statusCode());
        return id;
    }

    @Test
    void splitCatalogsDispatchAudiencesAndPrincipalBoundSessions() throws Exception {
        var c = settings();
        var backend = new JezeroServerTest.FakeBackend();
        try (var server = JezeroServer.start(c, backend, System.out, auth(c));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port(),
                    root = token("provider|owner", true),
                    ordinary = token("provider|owner", false);
            String os = session(http, base, "/mcp", ordinary), rs = session(http, base, RAW, root);
            var o = request(http, base, "/mcp", os, ordinary, LIST);
            assertFalse(o.body().contains("execute_gremlin"));
            for (String tool :
                    List.of(
                            "insert_source_trees",
                            "bind_source_concepts",
                            "get_source_concept_paths",
                            "get_source_results",
                            "lookup_search_terms",
                            "manage_graph")) assertTrue(o.body().contains(tool));
            var r = request(http, base, RAW, rs, root, LIST);
            assertTrue(r.body().contains("execute_gremlin"));
            assertFalse(r.body().contains("manage_graph"));
            assertFalse(r.body().contains("insert_source_trees"));
            assertTrue(
                    request(http, base, "/mcp", os, ordinary, call)
                            .body()
                            .contains("Tool unavailable"));
            String nonRoot = token("provider|manager", false),
                    ns = session(http, base, "/mcp", nonRoot);
            assertTrue(
                    request(http, base, "/mcp", ns, nonRoot, call)
                            .body()
                            .contains("Tool unavailable"));
            assertEquals(401, request(http, base, RAW, null, ordinary, LIST).statusCode());
            assertEquals(
                    403,
                    request(http, base, RAW, null, token("provider|manager", true), call)
                            .statusCode());
            assertEquals(404, request(http, base, RAW, os, root, LIST).statusCode());
            assertEquals(404, request(http, base, "/mcp", rs, ordinary, LIST).statusCode());
            assertEquals(
                    403,
                    request(http, base, RAW, rs, token("provider|other-root", true), call)
                            .statusCode());
            assertEquals(403, request(http, base, "/mcp", os, nonRoot, LIST).statusCode());
            assertEquals(0, backend.calls.get());
            assertEquals(200, request(http, base, RAW, rs, root, call).statusCode());
            assertEquals(1, backend.calls.get());
            String renewed =
                    sign(
                            claims().withAudience(ROOT_RESOURCE)
                                    .withExpiresAt(Instant.now().plusSeconds(900)),
                            key);
            assertEquals(200, request(http, base, RAW, rs, renewed, call).statusCode());
            assertEquals(2, backend.calls.get());
        }
    }

    @Test
    void connectionMetadataUsesTheAuthenticatedOrdinarySessionPrincipal() throws Exception {
        var c = settings();
        var backend = new JezeroServerTest.FakeBackend();
        String tool = "get_connection_metadata";
        String metadataCall = invoke(tool, Map.of());
        try (var server = JezeroServer.start(c, backend, System.out, auth(c));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String owner = sign(claims(), key);
            String manager = sign(claims().withSubject("provider|manager"), key);
            String ownerSession = session(http, base, "/mcp", owner);
            String managerSession = session(http, base, "/mcp", manager);
            assertTrue(request(http, base, "/mcp", ownerSession, owner, LIST).body().contains(tool));
            assertConnectionPrincipal(request(http, base, "/mcp", ownerSession, owner, metadataCall), "provider|owner");
            assertConnectionPrincipal(request(http, base, "/mcp", managerSession, manager, metadataCall), "provider|manager");
            assertEquals(403, request(http, base, "/mcp", ownerSession, manager, metadataCall).statusCode());
            assertEquals(401, request(http, base, "/mcp", ownerSession, null, metadataCall).statusCode());
            var extraArgument = request(http, base, "/mcp", ownerSession, owner,
                    invoke(tool, Map.of("principal", "provider|manager")));
            var rejected = toolResult(extraArgument);
            assertEquals(true, rejected.get("isError"));
            assertFalse(rejected.containsKey("structuredContent"));

            String root = token("provider|owner", true);
            String managementSession = session(http, base, RAW, root);
            assertFalse(request(http, base, RAW, managementSession, root, LIST).body().contains(tool));
            assertFalse(request(http, base, RAW, managementSession, root, metadataCall).body().contains("provider|owner"));
            assertEquals(0, backend.calls.get());
        }
    }

    private static void assertConnectionPrincipal(HttpResponse<String> response, String principal) {
        assertConnectionPrincipals(response, principal, List.of(principal));
    }

    private static void assertConnectionPrincipals(HttpResponse<String> response, String principal, List<String> equivalent) {
        var result = toolResult(response);
        var expected = Map.of("namespace", "sol_n2_", "principal", principalHash(principal),
                "equivalent_principals", equivalent.stream().map(ManagementSurfaceTest::principalHash).sorted().toList());
        assertEquals(expected, result.get("structuredContent"));
        var content = (List<?>) result.get("content");
        assertEquals(expected, Json.object((String) ((Map<?, ?>) content.getFirst()).get("text")));
    }

    private static String principalHash(String subject) {
        return TypedIds.securityPrincipal("sol_n2_", subject);
    }

    private static Map<?, ?> toolResult(HttpResponse<String> response) {
        assertEquals(200, response.statusCode(), response.body());
        String json = response.body().lines().filter(line -> line.startsWith("data:")).findFirst()
                .map(line -> line.substring("data:".length()).strip()).orElse(response.body());
        return (Map<?, ?>) Json.object(json).get("result");
    }

    @Test
    void rootLinksAndUnlinksConnectionPrincipalsAcrossRestart(@TempDir Path directory) throws Exception {
        var c = settings();
        c.setProperty(Configuration.DIRECTORY, directory.toString());
        c.setProperty("oauth.semantic-maintenance-subjects", "provider|manager");
        c.setProperty("oauth.semantic-maintenance-namespace", c.getProperty("namespace.primary-prefix"));
        String owner = "provider|owner", manager = "provider|manager", historical = "provider|historical";
        String rootToken = token(owner, true), managerRootToken = token(manager, true);
        String ownerToken = token(owner, false), managerToken = token(manager, false);
        String metadata = invoke("get_connection_metadata", Map.of());
        String link = principalChange("link-1", "link", principalHash(owner), principalHash(manager));
        Map<?, ?> original;
        try (var server = JezeroServer.start(c, new JezeroServerTest.FakeBackend(), System.out, auth(c));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String os = session(http, base, "/mcp", ownerToken), root = session(http, base, RAW, rootToken);
            String maintainer = session(http, base, RAW, managerRootToken);
            assertTrue(request(http, base, RAW, root, rootToken, LIST).body().contains(PrincipalEquivalence.TOOL));
            assertFalse(request(http, base, "/mcp", os, ownerToken, LIST).body().contains(PrincipalEquivalence.TOOL));
            assertTrue(request(http, base, "/mcp", os, ownerToken, link).body().contains("Tool unavailable"));
            assertFalse(request(http, base, RAW, maintainer, managerRootToken, LIST).body().contains(PrincipalEquivalence.TOOL));
            assertTrue(request(http, base, RAW, maintainer, managerRootToken, link).body().contains("Tool unavailable"));

            original = toolResult(request(http, base, RAW, root, rootToken, link));
            var originalData = (Map<?, ?>) original.get("structuredContent");
            assertEquals(true, originalData.get("changed"), original.toString());
            assertEquals(List.of(principalHash(owner), principalHash(manager)).stream().sorted().toList(),
                    originalData.get("principals"));
            assertEquals(original, toolResult(request(http, base, RAW, root, rootToken,
                    principalChange("link-1", "link", manager, owner))));
            var second = toolResult(request(http, base, RAW, root, rootToken,
                    principalChange("link-2", "link", manager, historical)));
            assertEquals(false, second.get("isError"), second.toString());
            assertConnectionPrincipals(request(http, base, "/mcp", os, ownerToken, metadata), owner,
                    List.of(historical, manager, owner));
            assertEquals(403, request(http, base, "/mcp", os, managerToken, metadata).statusCode());
            assertTrue(request(http, base, RAW, maintainer, managerRootToken, link).body().contains("Tool unavailable"));
        }
        try (var server = JezeroServer.start(c, new JezeroServerTest.FakeBackend(), System.out, auth(c));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String os = session(http, base, "/mcp", ownerToken), root = session(http, base, RAW, rootToken);
            String ms = session(http, base, "/mcp", managerToken);
            assertConnectionPrincipals(request(http, base, "/mcp", ms, managerToken, metadata), manager,
                    List.of(historical, manager, owner));
            assertEquals(true, toolResult(request(http, base, RAW, root, rootToken,
                    principalChange("link-1", "unlink", owner, manager))).get("isError"));
            var removed = toolResult(request(http, base, RAW, root, rootToken,
                    principalChange("unlink-1", "unlink", owner, manager)));
            assertEquals(true, ((Map<?, ?>) removed.get("structuredContent")).get("changed"));
            assertEquals(original, toolResult(request(http, base, RAW, root, rootToken, link)));
            assertConnectionPrincipal(request(http, base, "/mcp", os, ownerToken, metadata), owner);
            assertConnectionPrincipals(request(http, base, "/mcp", ms, managerToken, metadata), manager,
                    List.of(historical, manager));
        }
    }

    private static String principalChange(String operation, String action, String first, String second) {
        return invoke(PrincipalEquivalence.TOOL,
                Map.of("operation_id", operation, "action", action, "principals", List.of(first, second)));
    }

    @Test
    void staleOrdinarySessionCanReinitializeWithTheSameOAuthToken() throws Exception {
        var config = settings();
        String credential = token("provider|owner", false);
        String stale;
        try (var server = JezeroServer.start(config, new JezeroServerTest.FakeBackend(), System.out, auth(config));
                var http = HttpClient.newHttpClient()) {
            stale = session(http, "http://127.0.0.1:" + server.port(), "/mcp", credential);
        }
        try (var server = JezeroServer.start(config, new JezeroServerTest.FakeBackend(), System.out, auth(config));
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            var missing = request(http, base, "/mcp", stale, credential, LIST);
            assertEquals(404, missing.statusCode(), missing.body());
            assertTrue(missing.headers().firstValue("WWW-Authenticate").isEmpty());
            assertEquals("no-store", missing.headers().firstValue("Cache-Control").orElseThrow());
            String fresh = session(http, base, "/mcp", credential);
            assertNotEquals(stale, fresh);
            assertConnectionPrincipal(request(http, base, "/mcp", fresh, credential,
                    invoke("get_connection_metadata", Map.of())), "provider|owner");
        }
    }

    @Test
    void rawAdmissionFailsClosedAndMetadataIsSurfaceSpecific() throws Exception {
        var c = settings();
        var b = new JezeroServerTest.FakeBackend();
        try (var server = JezeroServer.start(c, b, System.out, auth(c));
                var h = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            for (String t :
                    Arrays.asList(
                            null,
                            "malformed",
                            sign(
                                    claims().withAudience(ROOT_RESOURCE)
                                            .withIssuer("https://wrong.test/"),
                                    key),
                            sign(
                                    claims().withAudience(ROOT_RESOURCE)
                                            .withExpiresAt(Instant.now().minusSeconds(10)),
                                    key)))
                assertEquals(401, request(h, base, RAW, null, t, call).statusCode());
            assertEquals(
                    403,
                    request(
                                    h,
                                    base,
                                    RAW,
                                    null,
                                    sign(
                                            claims().withAudience(ROOT_RESOURCE)
                                                    .withClaim("scope", "offline_access"),
                                            key),
                                    call)
                            .statusCode());
            for (String path : List.of("/mcp", RAW)) {
                var m =
                        h.send(
                                HttpRequest.newBuilder(
                                                URI.create(
                                                        base
                                                                + "/.well-known/oauth-protected-resource"
                                                                + path))
                                        .GET()
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                assertEquals(200, m.statusCode());
                assertEquals(
                        "https://graph.example.test" + path, Json.object(m.body()).get("resource"));
                var denied = request(h, base, path, null, null, call);
                assertTrue(
                        denied.headers()
                                .firstValue("WWW-Authenticate")
                                .orElseThrow()
                                .contains("oauth-protected-resource" + path));
            }
            assertEquals(0, b.calls.get());
        }
        var credential = "Bearer " + token("provider|owner", true);
        c.remove("oauth.root-subjects");
        assertEquals(
                HttpAuthorization.Failure.INSUFFICIENT_SCOPE,
                auth(c).managementSurface(c, RAW).authenticateRoot(credential));
        c.setProperty("oauth.root-subjects", "provider|not-admitted");
        assertThrows(IllegalArgumentException.class, () -> auth(c));
    }

    @Test
    void activatedRootRemovalRejectsAnAlreadyInitializedSession() throws Exception {
        var c = settings();
        String previousSession;
        String credential = token("provider|owner", true);
        try (var first =
                        JezeroServer.start(
                                c, new JezeroServerTest.FakeBackend(), System.out, auth(c));
                var h = HttpClient.newHttpClient()) {
            previousSession = session(h, "http://127.0.0.1:" + first.port(), RAW, credential);
        }
        c.remove("oauth.root-subjects");
        var backend = new JezeroServerTest.FakeBackend();
        try (var activated = JezeroServer.start(c, backend, System.out, auth(c));
                var h = HttpClient.newHttpClient()) {
            assertEquals(
                    403,
                    request(
                                    h,
                                    "http://127.0.0.1:" + activated.port(),
                                    RAW,
                                    previousSession,
                                    credential,
                                    call)
                            .statusCode());
            assertEquals(0, backend.calls.get());
        }
    }

    @Test
    void staticBearerAndStdioNeverAcquireRootImplicitly() throws Exception {
        var c = JezeroServerTest.settings();
        c.remove("root.principals");
        var auth = HttpAuthorization.create(c);
        var credential = "Bearer " + c.getProperty("mcp.bearer-token");
        assertEquals(
                HttpAuthorization.Failure.INSUFFICIENT_SCOPE, auth.authenticateRoot(credential));
        c.setProperty("management.enabled", "true");
        assertEquals(
                HttpAuthorization.Failure.INSUFFICIENT_SCOPE,
                HttpAuthorization.create(c).authenticateRoot(credential));
        c.setProperty("root.principals", auth.principal(credential));
        assertNull(HttpAuthorization.create(c).authenticateRoot(credential));
    }
}
