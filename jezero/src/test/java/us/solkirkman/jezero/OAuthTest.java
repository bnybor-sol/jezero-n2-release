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

import static us.solkirkman.jezero.auth.HttpAuthorization.Failure.*;

import com.auth0.jwk.Jwk;
import com.auth0.jwk.NetworkException;
import com.auth0.jwk.SigningKeyNotFoundException;
import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTCreator;
import com.auth0.jwt.algorithms.Algorithm;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import us.solkirkman.jezero.auth.HttpAuthorization;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Properties;

class OAuthTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    static KeyPair key;
    static KeyPair rotated;
    static final String ISSUER = "https://login.example.test/";
    static final String RESOURCE = "https://graph.example.test/mcp";

    @BeforeAll
    static void keys() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        key = generator.generateKeyPair();
        rotated = generator.generateKeyPair();
    }

    static Properties config() {
        Properties c = new Properties();
        c.setProperty("namespace.primary-prefix", "sol_n2_");
        c.setProperty("mcp.auth", "oauth2");
        c.setProperty("mcp.port", "0");
        c.setProperty("oauth.issuer", ISSUER);
        c.setProperty("oauth.resource", RESOURCE);
        c.setProperty("oauth.allowed-subjects", "provider|owner");
        c.setProperty("oauth.authorization-scopes", "graph:execute offline_access");
        return c;
    }

    static Jwk jwk(String kid, KeyPair pair) {
        RSAPublicKey publicKey = (RSAPublicKey) pair.getPublic();
        byte[] modulus = publicKey.getModulus().toByteArray();
        if (modulus[0] == 0) modulus = java.util.Arrays.copyOfRange(modulus, 1, modulus.length);
        return Jwk.fromValues(
                Map.of(
                        "kid",
                        kid,
                        "kty",
                        "RSA",
                        "alg",
                        "RS256",
                        "use",
                        "sig",
                        "n",
                        Base64.getUrlEncoder().withoutPadding().encodeToString(modulus),
                        "e",
                        "AQAB"));
    }

    static HttpAuthorization auth() {
        return new HttpAuthorization(
                config(),
                kid ->
                        switch (kid) {
                            case "first" -> jwk(kid, key);
                            case "second" -> jwk(kid, rotated);
                            default -> throw new SigningKeyNotFoundException("not found", null);
                        });
    }

    static JWTCreator.Builder claims() {
        return JWT.create()
                .withKeyId("first")
                .withIssuer(ISSUER)
                .withAudience(RESOURCE)
                .withSubject("provider|owner")
                .withExpiresAt(Instant.now().plusSeconds(600))
                .withClaim("scope", "graph:execute");
    }

    static String sign(JWTCreator.Builder claims, KeyPair pair) {
        return claims.sign(
                Algorithm.RSA256(
                        (RSAPublicKey) pair.getPublic(), (RSAPrivateKey) pair.getPrivate()));
    }

    static HttpAuthorization.Failure check(HttpAuthorization auth, JWTCreator.Builder builder) {
        return auth.authenticate("Bearer " + sign(builder, key));
    }

    @Test
    void validatesSignaturesClaimsAndExplicitSubjects() {
        var auth = auth();
        assertNull(check(auth, claims()));
        assertEquals(
                INVALID_TOKEN, check(auth, claims().withIssuer("https://other.example.test/")));
        assertEquals(
                INVALID_TOKEN,
                check(auth, claims().withAudience("https://other.example.test/mcp")));
        assertEquals(INVALID_TOKEN, check(auth, claims().withSubject("provider|stranger")));
        assertEquals(
                INVALID_TOKEN, check(auth, claims().withExpiresAt(Instant.now().minusSeconds(1))));
        assertEquals(
                INVALID_TOKEN, check(auth, claims().withNotBefore(Instant.now().plusSeconds(60))));
        assertEquals(INVALID_TOKEN, check(auth, claims().withNullClaim("exp")));
        assertEquals(
                INVALID_TOKEN, check(auth, claims().withHeader(Map.of("crit", List.of("custom")))));
        assertEquals(
                INVALID_TOKEN,
                auth.authenticate("Bearer " + claims().sign(Algorithm.HMAC256("test-only"))));
        assertEquals(INVALID_TOKEN, auth.authenticate("Bearer " + sign(claims(), rotated)));
        assertEquals(INVALID_TOKEN, auth.authenticate("Bearer malformed"));
        assertEquals(INVALID_TOKEN, auth.authenticate(null));
        assertEquals(
                INSUFFICIENT_SCOPE, check(auth, claims().withClaim("scope", "offline_access")));
        assertNull(check(auth, claims().withClaim("scope", "offline_access graph:execute")));
        assertNull(
                check(
                        auth,
                        claims().withNullClaim("scope")
                                .withArrayClaim("scp", new String[] {"graph:execute"})));
    }

    @Test
    void rotatesKeysAndDistinguishesTemporaryOutages() {
        assertNull(auth().authenticate("Bearer " + sign(claims().withKeyId("second"), rotated)));
        assertEquals(INVALID_TOKEN, check(auth(), claims().withKeyId("unknown")));
        var unavailable =
                new HttpAuthorization(
                        config(),
                        kid -> {
                            throw new NetworkException("test outage", null);
                        });
        assertEquals(KEYS_UNAVAILABLE, check(unavailable, claims()));
    }

    @Test
    void validatesConfigurationAndScopeSeparation() {
        var c = config();
        c.remove("oauth.allowed-subjects");
        assertThrows(
                IllegalArgumentException.class,
                () -> new HttpAuthorization(c, kid -> jwk(kid, key)));
        c.setProperty("oauth.allowed-subjects", ",");
        assertThrows(
                IllegalArgumentException.class,
                () -> new HttpAuthorization(c, kid -> jwk(kid, key)));
        c.setProperty("oauth.allowed-subjects", "provider|owner");
        c.setProperty("oauth.issuer", "http://localhost/");
        assertThrows(
                IllegalArgumentException.class,
                () -> new HttpAuthorization(c, kid -> jwk(kid, key)));
        c.setProperty("oauth.issuer", ISSUER);
        c.setProperty("oauth.resource", RESOURCE + "/other");
        assertThrows(
                IllegalArgumentException.class,
                () -> new HttpAuthorization(c, kid -> jwk(kid, key)));
        assertEquals(
                List.of("graph:execute", "offline_access", "graph:manage"),
                auth().metadata().get("scopes_supported"));
        assertTrue(Json.string(auth().toolMetadata()).contains("offline_access"));
        assertTrue(
                auth().challenge(INVALID_TOKEN, true)
                        .contains("scope=\"graph:execute offline_access\""));
        assertFalse(auth().challenge(INVALID_TOKEN, true).contains("error="));
    }

    @Test
    void overlayAudienceDoesNotGrantOrdinaryOrManagementAdmission() {
        var c = config();
        c.setProperty("oauth.root-subjects", "provider|owner");
        c.setProperty("oauth.management-subjects", "provider|owner");
        var ordinary = new HttpAuthorization(c, kid -> jwk(kid, key));
        var management = ordinary.managementSurface(c, "/management/mcp");
        var overlay = ordinary.overlaySurface(c, "/overlay/mcp", java.util.Set.of("provider|linking"), management);
        String overlayResource = "https://graph.example.test/overlay/mcp";
        var linkingClaims = claims().withSubject("provider|linking").withClaim("scope", "graph:execute graph:manage");
        String signing = "Bearer " + sign(linkingClaims.withAudience(overlayResource), key);
        assertNull(overlay.authenticate(signing));
        assertEquals(INSUFFICIENT_SCOPE, overlay.authenticateManagementSurface(signing));
        assertEquals(INVALID_TOKEN, ordinary.authenticate(signing));
        assertEquals(INVALID_TOKEN, management.authenticate(signing));
        assertEquals(INVALID_TOKEN, check(overlay, claims()));
        assertNull(check(overlay, linkingClaims.withAudience(overlayResource, ISSUER + "userinfo")));
        assertNull(check(overlay, linkingClaims.withAudience(ISSUER + "userinfo", overlayResource)));
        assertEquals(INVALID_TOKEN, check(overlay, linkingClaims.withAudience(overlayResource, RESOURCE)));
        assertEquals(INVALID_TOKEN, check(overlay,
                linkingClaims.withAudience(overlayResource, "https://other.example.test/userinfo")));
        assertEquals(INVALID_TOKEN, check(overlay,
                linkingClaims.withAudience(overlayResource, ISSUER + "userinfo", RESOURCE)));
        assertEquals(List.of("graph:execute", "offline_access"), overlay.metadata().get("scopes_supported"));
        assertThrows(IllegalArgumentException.class,
                () -> ordinary.overlaySurface(c, "/management/mcp", java.util.Set.of("provider|linking"), management));
    }

    static HttpResponse<String> post(
            HttpClient http, String base, String session, String token, String body)
            throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(base + "/mcp"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json, text/event-stream");
        if (session != null)
            request.header("Mcp-Session-Id", session).header("MCP-Protocol-Version", "2025-06-18");
        if (token != null) request.header("Authorization", "Bearer " + token);
        return http.send(
                request.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    static String call =
            "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/call\",\"params\":{\"name\":\"execute_gremlin\",\"arguments\":{\"query\":\"g.V()\"}}}";

    @Test
    void httpDiscoveryChallengesRenewalAndNoOrdinaryRawExecution() throws Exception {
        var backend = new JezeroServerTest.FakeBackend();
        try (var server = JezeroServer.start(config(), backend, System.out, auth());
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            var metadata =
                    http.send(
                            HttpRequest.newBuilder(
                                            URI.create(
                                                    base
                                                            + "/.well-known/oauth-protected-resource/mcp"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(200, metadata.statusCode());
            assertEquals(RESOURCE, Json.object(metadata.body()).get("resource"));
            assertEquals(
                    List.of("graph:execute", "offline_access", "graph:manage"),
                    Json.object(metadata.body()).get("scopes_supported"));
            var missing = post(http, base, null, null, call);
            assertEquals(401, missing.statusCode());
            assertTrue(
                    missing.headers()
                            .firstValue("WWW-Authenticate")
                            .orElseThrow()
                            .contains("resource_metadata="));
            assertTrue(
                    missing.headers()
                            .firstValue("WWW-Authenticate")
                            .orElseThrow()
                            .contains("scope=\"graph:execute offline_access\""));
            assertTrue(missing.body().contains("mcp/www_authenticate"));
            assertEquals(7, Json.object(missing.body()).get("id"));
            assertEquals(0, backend.calls.get());
            String token = sign(claims(), key);
            var init =
                    post(
                            http,
                            base,
                            null,
                            token,
                            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"test\",\"version\":\"1\"}}}");
            assertEquals(200, init.statusCode(), init.body());
            String session = init.headers().firstValue("Mcp-Session-Id").orElseThrow();
            assertEquals(
                    202,
                    post(
                                    http,
                                    base,
                                    session,
                                    token,
                                    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}")
                            .statusCode());
            var catalog =
                    post(
                            http,
                            base,
                            session,
                            token,
                            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}");
            assertEquals(200, catalog.statusCode());
            assertTrue(catalog.body().contains("securitySchemes"));
            assertTrue(catalog.body().contains("offline_access"));
            var expired =
                    post(
                            http,
                            base,
                            session,
                            sign(claims().withExpiresAt(Instant.now().minusSeconds(5)), key),
                            call);
            assertEquals(401, expired.statusCode());
            assertTrue(expired.body().contains("invalid_token"));
            assertEquals(0, backend.calls.get());
            var scope =
                    post(
                            http,
                            base,
                            session,
                            sign(claims().withClaim("scope", "offline_access"), key),
                            call);
            assertEquals(403, scope.statusCode());
            assertTrue(scope.body().contains("insufficient_scope"));
            assertEquals(0, backend.calls.get());
            var renewed =
                    post(
                            http,
                            base,
                            session,
                            sign(claims().withExpiresAt(Instant.now().plusSeconds(900)), key),
                            call);
            assertEquals(200, renewed.statusCode(), renewed.body());
            assertTrue(renewed.body().contains("Tool unavailable"));
            assertEquals(0, backend.calls.get());
            assertFalse(expired.body().contains(token));
        }
    }

    @Test
    void keyOutageDoesNotTriggerReauthenticationOrExecute() throws Exception {
        var backend = new JezeroServerTest.FakeBackend();
        var auth =
                new HttpAuthorization(
                        config(),
                        kid -> {
                            throw new NetworkException("test outage", null);
                        });
        try (var server = JezeroServer.start(config(), backend, System.out, auth);
                var http = HttpClient.newHttpClient()) {
            var response =
                    post(
                            http,
                            "http://127.0.0.1:" + server.port(),
                            null,
                            sign(claims(), key),
                            call);
            assertEquals(503, response.statusCode());
            assertTrue(response.headers().firstValue("WWW-Authenticate").isEmpty());
            assertEquals("30", response.headers().firstValue("Retry-After").orElseThrow());
            assertFalse(response.body().contains("mcp/www_authenticate"));
            assertEquals(0, backend.calls.get());
        }
    }

    @Test
    void managementRequiresDelegatedScopeAndConfiguredAdministratorEveryRequest() throws Exception {
        var c = config();
        c.setProperty("oauth.allowed-subjects", "provider|owner,provider|ordinary");
        c.setProperty("oauth.management-subjects", "provider|owner");
        var authentication = new HttpAuthorization(c, kid -> jwk(kid, key));
        assertEquals(
                INSUFFICIENT_SCOPE,
                authentication.authenticate("Bearer " + sign(claims(), key), true));
        assertNull(
                authentication.authenticate(
                        "Bearer "
                                + sign(
                                        claims().withClaim("scope", "graph:execute graph:manage"),
                                        key),
                        true));
        assertEquals(
                INSUFFICIENT_SCOPE,
                authentication.authenticate(
                        "Bearer "
                                + sign(
                                        claims().withSubject("provider|ordinary")
                                                .withClaim("scope", "graph:execute graph:manage")
                                                .withArrayClaim(
                                                        "permissions",
                                                        new String[] {"graph:manage"}),
                                        key),
                        true));
        assertEquals(
                INSUFFICIENT_SCOPE,
                authentication.authenticate(
                        "Bearer "
                                + sign(
                                        claims().withArrayClaim(
                                                        "permissions",
                                                        new String[] {"graph:manage"})
                                                .withClaim("role", "administrator"),
                                        key),
                        true));
        var managementCalls = new java.util.concurrent.atomic.AtomicInteger();
        var backend =
                new JezeroServerTest.FakeBackend() {
                    @Override
                    public Map<String, Object> manageGraph(Map<String, Object> r) {
                        managementCalls.incrementAndGet();
                        return Map.of(
                                "status",
                                "succeeded",
                                "changed",
                                false,
                                "backend",
                                "fixture",
                                "target",
                                "fixture",
                                "data",
                                Map.of());
                    }
                };
        String management =
                "{\"jsonrpc\":\"2.0\",\"id\":91,\"method\":\"tools/call\",\"params\":{\"name\":\"manage_graph\",\"arguments\":{\"request\":{\"operation\":\"capabilities\"}}}}";
        try (var server = JezeroServer.start(c, backend, System.out, authentication);
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String execute = sign(claims(), key);
            var init =
                    post(
                            http,
                            base,
                            null,
                            execute,
                            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"test\",\"version\":\"1\"}}}");
            String session = init.headers().firstValue("Mcp-Session-Id").orElseThrow();
            post(
                    http,
                    base,
                    session,
                    execute,
                    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
            var denied = post(http, base, session, execute, management);
            assertEquals(403, denied.statusCode());
            assertEquals(91, Json.object(denied.body()).get("id"));
            assertTrue(denied.body().contains("graph:manage"));
            assertTrue(denied.body().contains("mcp/www_authenticate"));
            assertEquals(0, managementCalls.get());
            String admin = sign(claims().withClaim("scope", "graph:execute graph:manage"), key);
            assertEquals(200, post(http, base, session, admin, management).statusCode());
            assertEquals(1, managementCalls.get());
            assertEquals(403, post(http, base, session, execute, management).statusCode());
            assertEquals(1, managementCalls.get());
            assertEquals(200, post(http, base, session, execute, call).statusCode());
            assertEquals(0, backend.calls.get());
            var catalog =
                    post(
                            http,
                            base,
                            session,
                            execute,
                            "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/list\"}");
            assertTrue(catalog.body().contains("oneOf"));
            assertTrue(catalog.body().contains("ensure_schema"));
            assertTrue(catalog.body().contains("graph:manage"));
        }
    }

    @Test
    void staticManagementPrivilegeIsAbsentByDefault() {
        var c = new Properties();
        c.setProperty("namespace.primary-prefix", "sol_n2_");
        c.setProperty("mcp.bearer-token", "test-only");
        assertNull(HttpAuthorization.create(c).authenticate("Bearer test-only"));
        assertEquals(
                INSUFFICIENT_SCOPE,
                HttpAuthorization.create(c).authenticate("Bearer test-only", true));
        c.setProperty("management.enabled", "true");
        assertNull(HttpAuthorization.create(c).authenticate("Bearer test-only", true));
    }

    @Test
    void bulkToolsReceiveVerifiedSubjectWithoutManagementScope() throws Exception {
        var backend =
                new JezeroServerTest.FakeBackend() {
                    @Override
                    public Map<String, Object> dataOperation(
                            String tool, Map<String, Object> request, String principal) {
                        return Map.of("status", "complete", "principal", principal, "tool", tool);
                    }
                };
        try (var server = JezeroServer.start(config(), backend, System.out, auth());
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port();
            String token = sign(claims(), key);
            var init =
                    post(
                            http,
                            base,
                            null,
                            token,
                            Json.string(
                                    Map.of(
                                            "jsonrpc",
                                            "2.0",
                                            "id",
                                            1,
                                            "method",
                                            "initialize",
                                            "params",
                                            Map.of(
                                                    "protocolVersion",
                                                    "2025-06-18",
                                                    "capabilities",
                                                    Map.of(),
                                                    "clientInfo",
                                                    Map.of(
                                                            "name",
                                                            "bulk-oauth",
                                                            "version",
                                                            "1")))));
            String session = init.headers().firstValue("Mcp-Session-Id").orElseThrow();
            post(
                    http,
                    base,
                    session,
                    token,
                    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
            var response =
                    post(
                            http,
                            base,
                            session,
                            token,
                            Json.string(
                                    Map.of(
                                            "jsonrpc",
                                            "2.0",
                                            "id",
                                            2,
                                            "method",
                                            "tools/call",
                                            "params",
                                            Map.of(
                                                    "name",
                                                    "get_source_concept_paths",
                                                    "arguments",
                                                    Map.of("request", Map.of())))));
            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("provider|owner"), response.body());
            assertFalse(response.body().contains(token));
        }
    }
}
