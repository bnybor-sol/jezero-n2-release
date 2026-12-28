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

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;

import org.junit.jupiter.api.Test;

import us.solkirkman.jezero.api.Backend;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class JezeroServerTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    static Properties settings() {
        Properties config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty("mcp.transport", "http");
        config.setProperty("mcp.port", "0");
        config.setProperty("mcp.path", "/rpc");
        config.setProperty("mcp.bearer-token", UUID.randomUUID().toString());
        config.setProperty(
                "root.principals",
                us.solkirkman.jezero.auth.HttpAuthorization.create(config)
                        .principal("Bearer " + config.getProperty("mcp.bearer-token")));
        return config;
    }

    static McpSyncClient client(JezeroServer server, Properties config) {
        var transport =
                HttpClientStreamableHttpTransport.builder("http://127.0.0.1:" + server.port())
                        .endpoint("/rpc/management/mcp")
                        .requestBuilder(
                                HttpRequest.newBuilder()
                                        .header(
                                                "Authorization",
                                                "Bearer " + config.getProperty("mcp.bearer-token")))
                        .build();
        return McpClient.sync(transport).requestTimeout(Duration.ofSeconds(10)).build();
    }

    @Test
    void structuredResultUsesAvailableTransportWithoutDuplicatingLargeText() {
        var data = Map.<String, Object>of("text", "x".repeat(2048));
        var response = JezeroServer.packResponse(data, false, 3072);
        assertEquals(data, response.structuredContent());
        assertFalse(response.isError());
        assertTrue(Json.bytes(response) < 3072);
    }

    @Test
    void standaloneStreamsReturnImmediatelyWithoutHoldingProxyConnections() throws Exception {
        Properties config = settings();
        FakeBackend backend = new FakeBackend();
        try (var server = JezeroServer.start(config, backend);
                var http = HttpClient.newHttpClient()) {
            URI endpoint = URI.create("http://127.0.0.1:" + server.port() + "/rpc");
            String authorization = "Bearer " + config.getProperty("mcp.bearer-token");
            String initialize =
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
                                            Map.of("name", "proxy-regression", "version", "1"))));
            var initialized =
                    http.send(
                            HttpRequest.newBuilder(endpoint)
                                    .header("Authorization", authorization)
                                    .header("Content-Type", "application/json")
                                    .header("Accept", "application/json, text/event-stream")
                                    .POST(HttpRequest.BodyPublishers.ofString(initialize))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(200, initialized.statusCode());
            String session = initialized.headers().firstValue("Mcp-Session-Id").orElseThrow();
            // An initialized client's optional GET used to remain silent and open forever.
            var stream =
                    http.sendAsync(
                            HttpRequest.newBuilder(endpoint)
                                    .header("Authorization", authorization)
                                    .header("Mcp-Session-Id", session)
                                    .header("Accept", "text/event-stream")
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            try {
                var response = stream.get(2, TimeUnit.SECONDS);
                assertEquals(405, response.statusCode());
                assertEquals("POST, DELETE", response.headers().firstValue("Allow").orElseThrow());
                assertEquals(0, backend.calls.get());
            } finally {
                stream.cancel(true);
            }
        }
    }

    @Test
    void repeatedToolResponsesCompleteAndLeaveTheSessionUsable() throws Exception {
        Properties config = settings();
        FakeBackend backend = new FakeBackend();
        try (var server = JezeroServer.start(config, backend);
                var client = client(server, config)) {
            client.initialize();
            for (int i = 0; i < 160; i++) {
                String query = "source-batch-" + i;
                var result =
                        client.callTool(
                                new McpSchema.CallToolRequest(
                                        "execute_gremlin", Map.of("query", query)));
                assertFalse(Boolean.TRUE.equals(result.isError()));
                assertEquals(Map.of("results", List.of(query)), result.structuredContent());
            }
            assertEquals(160, backend.calls.get());
            assertEquals(1, client.listTools().tools().size());
        }
    }

    @Test
    void exposesOnlyExecuteAndHandlesBackendFailures() throws Exception {
        Properties config = settings();
        FakeBackend backend = new FakeBackend();
        try (var server = JezeroServer.start(config, backend);
                var client = client(server, config)) {
            client.initialize();
            assertEquals(
                    List.of("execute_gremlin"),
                    client.listTools().tools().stream().map(McpSchema.Tool::name).toList());
            assertNull(client.getServerCapabilities().resources());
            assertNull(client.getServerCapabilities().prompts());
            var result =
                    client.callTool(
                            new McpSchema.CallToolRequest(
                                    "execute_gremlin", Map.of("query", "g.V()")));
            assertFalse(Boolean.TRUE.equals(result.isError()));
            assertEquals(Map.of("results", List.of("g.V()")), result.structuredContent());
            var failure =
                    client.callTool(
                            new McpSchema.CallToolRequest(
                                    "execute_gremlin", Map.of("query", "fail")));
            assertTrue(failure.isError());
            assertTrue(Json.string(failure).contains("test query failed"));
        }
        assertTrue(backend.closed);
    }

    @Test
    void rejectsMissingTokenBadOriginAndUnlistedHostBeforeBackendExecution() throws Exception {
        Properties config = settings();
        FakeBackend backend = new FakeBackend();
        try (var server = JezeroServer.start(config, backend);
                var http = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.port() + "/rpc";
            var missing =
                    http.send(
                            HttpRequest.newBuilder(URI.create(base))
                                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                                    .header("Content-Type", "application/json")
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(401, missing.statusCode());
            var origin =
                    http.send(
                            HttpRequest.newBuilder(URI.create(base))
                                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                                    .header(
                                            "Authorization",
                                            "Bearer " + config.getProperty("mcp.bearer-token"))
                                    .header("Origin", "https://untrusted.invalid")
                                    .header("Content-Type", "application/json")
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(403, origin.statusCode());
            var host =
                    http.send(
                            HttpRequest.newBuilder(
                                            URI.create(
                                                    "http://localhost:" + server.port() + "/rpc"))
                                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                                    .header("Content-Type", "application/json")
                                    .header(
                                            "Authorization",
                                            "Bearer " + config.getProperty("mcp.bearer-token"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(403, host.statusCode());
            assertEquals(0, backend.calls.get());
        }
    }

    @Test
    void limitsReturnedToolPayload() throws Exception {
        Properties config = settings();
        config.setProperty("mcp.max-response-bytes", "4096");
        FakeBackend backend = new FakeBackend();
        try (var server = JezeroServer.start(config, backend);
                var client = client(server, config)) {
            client.initialize();
            var result =
                    client.callTool(
                            new McpSchema.CallToolRequest(
                                    "execute_gremlin", Map.of("query", "x".repeat(5000))));
            assertTrue(result.isError());
            assertTrue(Json.string(result).contains("may have committed"));
        }
    }

    @Test
    void failedConfigurationDoesNotStartServer() {
        Properties config = settings();
        FakeBackend backend =
                new FakeBackend() {
                    @Override
                    public boolean configure(Properties properties) {
                        return false;
                    }
                };
        assertThrows(IllegalStateException.class, () -> JezeroServer.start(config, backend));
        assertTrue(backend.closed);
        config.remove("mcp.bearer-token");
        assertThrows(
                IllegalArgumentException.class,
                () -> JezeroServer.start(config, new FakeBackend()));
    }

    static class FakeBackend implements Backend {
        final AtomicInteger calls = new AtomicInteger();
        boolean closed;

        @Override
        public boolean configure(Properties config) {
            return true;
        }

        @Override
        public List<Object> executeGremlin(String query) {
            calls.incrementAndGet();
            if (query.equals("fail")) throw new IllegalArgumentException("test query failed");
            return List.of(query);
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
