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

package us.solkirkman.jezero.api;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.Test;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

class NeptuneBackendTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    static Properties config(HttpServer server) {
        Properties config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(
                "neptune.endpoint",
                "http://127.0.0.1:" + server.getAddress().getPort() + "/gremlin");
        config.setProperty("neptune.allow-http", "true");
        config.setProperty("neptune.auth", "none");
        return config;
    }

    @Test
    void sendsQueriesSignsIamAndPreservesGraphson() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/gremlin",
                exchange -> {
                    requests.incrementAndGet();
                    assertEquals("POST", exchange.getRequestMethod());
                    assertEquals(
                            us.solkirkman.jezero.query.NamespaceGremlin.compile(
                                            "g.V().count()", new Namespaces("sol_n2_", List.of()))
                                    .query(),
                            Json.object(
                                            new String(
                                                    exchange.getRequestBody().readAllBytes(),
                                                    StandardCharsets.UTF_8))
                                    .get("gremlin"));
                    assertTrue(
                            exchange.getRequestHeaders()
                                    .getFirst("Authorization")
                                    .contains("/test-region-1/neptune-db/aws4_request"));
                    assertEquals(
                            "test-session",
                            exchange.getRequestHeaders().getFirst("X-Amz-Security-Token"));
                    byte[] response =
                            Json.string(
                                            Map.of(
                                                    "status",
                                                    Map.of("code", 200),
                                                    "result",
                                                    Map.of(
                                                            "data",
                                                            Map.of(
                                                                    "@type",
                                                                    "g:List",
                                                                    "@value",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "@type",
                                                                                    "g:Int64",
                                                                                    "@value",
                                                                                    2))))))
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    exchange.close();
                });
        server.start();
        try (Backend backend = new NeptuneBackend()) {
            Properties config = config(server);
            config.setProperty("neptune.auth", "iam");
            config.setProperty("neptune.region", "test-region-1");
            config.setProperty("neptune.aws.access-key-id", "test-key");
            config.setProperty("neptune.aws.secret-access-key", "test-secret");
            config.setProperty("neptune.aws.session-token", "test-session");
            assertTrue(backend.configure(config));
            assertEquals(
                    List.of(Map.of("@type", "g:Int64", "@value", 2)),
                    backend.executeGremlin("g.V().count()"));
            assertEquals(1, requests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void failsWithoutRetryingHttpErrors() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/gremlin",
                exchange -> {
                    requests.incrementAndGet();
                    exchange.sendResponseHeaders(500, -1);
                    exchange.close();
                });
        server.start();
        try (Backend backend = new NeptuneBackend()) {
            assertTrue(backend.configure(config(server)));
            assertThrows(IllegalStateException.class, () -> backend.executeGremlin("g.inject(1)"));
            assertEquals(1, requests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void retriesLambdaAdmissionThrottlesWithoutRetryingUnknownOutcomes() throws Exception {
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/lambda", exchange -> {
            exchange.getRequestBody().readAllBytes();
            int request = requests.incrementAndGet();
            if (request == 1 || request > 2) {
                exchange.sendResponseHeaders(request == 1 ? 429 : 503, -1);
            } else {
                byte[] body = "{\"result\":{\"data\":[]}}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();
        try (var backend = new NeptuneBackend()) {
            assertTrue(backend.configure(config(server)));
            var invocation = NeptuneBackend.class.getDeclaredField("lambdaInvocation");
            invocation.setAccessible(true);
            invocation.set(backend, URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/lambda"));
            long started = System.nanoTime();
            assertEquals(List.of(), backend.executeGremlin("g.V()"));
            assertTrue(System.nanoTime() - started >= 100_000_000L);
            assertEquals(2, requests.get());
            assertThrows(NeptuneBackend.TransportUnavailable.class, () -> backend.executeGremlin("g.V()"));
            assertEquals(3, requests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(10)
    void aMutationGetsTheNextPacedLambdaSlotAheadOfAWaitingRead() throws Exception {
        try (var backend = new NeptuneBackend(); var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var admissionField = NeptuneBackend.class.getDeclaredField("readAdmission");
            admissionField.setAccessible(true);
            Object admission = admissionField.get(backend);
            Class<?> type = admission.getClass();
            var awaitAdmission = type.getDeclaredMethod("awaitLambdaAdmission", boolean.class);
            awaitAdmission.setAccessible(true);
            var pacing = type.getDeclaredField("pacingLambda");
            var nextRequest = type.getDeclaredField("nextLambdaRequest");
            var paceUntil = type.getDeclaredField("paceLambdaUntil");
            var waiting = type.getDeclaredField("pacedMutationsWaiting");
            for (var field : List.of(pacing, nextRequest, paceUntil, waiting))
                field.setAccessible(true);
            synchronized (admission) {
                pacing.setBoolean(admission, true);
                nextRequest.setLong(admission, System.nanoTime() + TimeUnit.SECONDS.toNanos(7));
                paceUntil.setLong(admission, System.nanoTime() + TimeUnit.SECONDS.toNanos(8));
            }
            var order = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var readStarted = new CountDownLatch(1);
            var read = callers.submit(() -> {
                readStarted.countDown();
                awaitAdmission.invoke(admission, false);
                order.add("read");
                return null;
            });
            assertTrue(readStarted.await(1, TimeUnit.SECONDS));
            var mutation = callers.submit(() -> {
                awaitAdmission.invoke(admission, true);
                order.add("mutation");
                return null;
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            for (;;) {
                synchronized (admission) {
                    if (waiting.getInt(admission) != 0) {
                        nextRequest.setLong(admission, System.nanoTime());
                        admission.notifyAll();
                        break;
                    }
                }
                assertTrue(System.nanoTime() < deadline, "Mutation reached the paced gate");
                Thread.sleep(1);
            }
            mutation.get(2, TimeUnit.SECONDS);
            read.get(2, TimeUnit.SECONDS);
            assertEquals(List.of("mutation", "read"), order);
        }
    }

    @Test
    void routesReadsAndNativeMutationsToTheirDedicatedLambdaTargets() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var paths = new java.util.concurrent.CopyOnWriteArrayList<String>();
        for (String path : List.of("/read", "/write")) server.createContext(path, exchange -> {
            try {
                exchange.getRequestBody().readAllBytes();
                paths.add(exchange.getRequestURI().getPath());
                byte[] body = "{\"result\":{\"data\":[]}}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (var backend = new NeptuneBackend()) {
            assertTrue(backend.configure(config(server)));
            String address = "http://127.0.0.1:" + server.getAddress().getPort();
            var reader = NeptuneBackend.class.getDeclaredField("lambdaInvocation");
            var writer = NeptuneBackend.class.getDeclaredField("lambdaWriteInvocation");
            reader.setAccessible(true);
            writer.setAccessible(true);
            reader.set(backend, URI.create(address + "/read"));
            writer.set(backend, URI.create(address + "/write"));
            assertEquals(List.of(), backend.executeGremlin("g.V()"));
            var submitWrite = NeptuneBackend.class.getDeclaredMethod("submitNativeWrite", java.util.function.Supplier.class);
            var query = NeptuneBackend.class.getDeclaredMethod("bulkQuery", String.class);
            submitWrite.setAccessible(true);
            query.setAccessible(true);
            submitWrite.invoke(backend, (java.util.function.Supplier<Object>) () -> {
                try {
                    return query.invoke(backend, "g.inject(1)");
                } catch (ReflectiveOperationException e) {
                    throw new AssertionError(e);
                }
            });
            assertEquals(List.of(), backend.executeGremlin("g.V()"));
            assertEquals(List.of("/read", "/write", "/read"), paths);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void admitsConcurrentManagedRequestsWithLargeResponseAllowance() throws Exception {
        int concurrentRequests = 8;
        var received = new CountDownLatch(concurrentRequests);
        var releaseResponses = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var handlers = Executors.newFixedThreadPool(concurrentRequests);
        var callers = Executors.newFixedThreadPool(concurrentRequests);
        server.setExecutor(handlers);
        server.createContext("/gremlin", exchange -> {
            try {
                exchange.getRequestBody().readAllBytes();
                received.countDown();
                if (releaseResponses.await(15, TimeUnit.SECONDS)) {
                    byte[] response = "{\"result\":{\"data\":[]}}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (var backend = new NeptuneBackend()) {
            var config = config(server);
            config.setProperty("neptune.max-response-bytes", "5500000");
            assertTrue(backend.configure(config));
            // Managed workers call bulkQuery directly. Raw Gremlin has its own synchronization.
            var bulkQuery = NeptuneBackend.class.getDeclaredMethod("bulkQuery", String.class);
            bulkQuery.setAccessible(true);
            var requests = IntStream.range(0, concurrentRequests)
                    .mapToObj(i -> callers.submit(() -> bulkQuery.invoke(backend, "g.inject(1)")))
                    .toList();
            try {
                assertTrue(received.await(10, TimeUnit.SECONDS), "all eight requests must be in flight together");
            } finally {
                releaseResponses.countDown();
            }
            for (var request : requests) {
                assertEquals(List.of(), request.get(10, TimeUnit.SECONDS));
            }
        } finally {
            releaseResponses.countDown();
            server.stop(0);
            callers.shutdownNow();
            handlers.shutdownNow();
        }
    }

    @Test
    void writeAdmissionLetsReadsPassAnOccupiedWriterSlot() throws Exception {
        var firstWrite = new CountDownLatch(1);
        var secondWrite = new CountDownLatch(1);
        var secondStarted = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var handlers = Executors.newFixedThreadPool(3);
        var callers = Executors.newFixedThreadPool(3);
        server.setExecutor(handlers);
        server.createContext("/gremlin", exchange -> {
            try {
                Object query = Json.object(new String(exchange.getRequestBody().readAllBytes(),
                        StandardCharsets.UTF_8)).get("gremlin");
                if ("g.inject(1)".equals(query)) {
                    firstWrite.countDown();
                    releaseFirst.await(10, TimeUnit.SECONDS);
                } else if ("g.inject(2)".equals(query)) {
                    secondWrite.countDown();
                }
                byte[] response = "{\"result\":{\"data\":[]}}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (var backend = new NeptuneBackend()) {
            var config = config(server);
            config.setProperty("neptune.max-concurrent-writes", "1");
            assertTrue(backend.configure(config));
            var query = NeptuneBackend.class.getDeclaredMethod("bulkQuery", String.class);
            query.setAccessible(true);
            var write = NeptuneBackend.class.getDeclaredMethod("submitNativeWrite", Supplier.class);
            write.setAccessible(true);
            java.util.function.Function<String, Object> request = gremlin -> {
                try {
                    return query.invoke(backend, gremlin);
                } catch (ReflectiveOperationException error) {
                    throw new IllegalStateException(error);
                }
            };
            var first = callers.submit(() -> write.invoke(backend, (Supplier<Object>) () -> request.apply("g.inject(1)")));
            try {
                assertTrue(firstWrite.await(5, TimeUnit.SECONDS));
                var second = callers.submit(() -> {
                    secondStarted.countDown();
                    return write.invoke(backend, (Supplier<Object>) () -> request.apply("g.inject(2)"));
                });
                assertTrue(secondStarted.await(5, TimeUnit.SECONDS));
                assertEquals(List.of(), callers.submit(() -> request.apply("g.inject(3)")).get(5, TimeUnit.SECONDS));
                assertFalse(secondWrite.await(200, TimeUnit.MILLISECONDS));
                releaseFirst.countDown();
                assertEquals(List.of(), first.get(5, TimeUnit.SECONDS));
                assertEquals(List.of(), second.get(5, TimeUnit.SECONDS));
                assertEquals(0, secondWrite.getCount());
            } finally {
                releaseFirst.countDown();
            }
        } finally {
            server.stop(0);
            callers.shutdownNow();
            handlers.shutdownNow();
        }
    }

    @Test
    void readsPastTheRetiredNativeResponseBudget() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/gremlin",
                exchange -> {
                    byte[] bytes = Json.string(Map.of("status", Map.of("code", 200),
                            "result", Map.of("data", List.of("x".repeat(4096)))))
                            .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, bytes.length);
                    try {
                        exchange.getResponseBody().write(bytes);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try (Backend backend = new NeptuneBackend()) {
            Properties config = config(server);
            config.setProperty("neptune.max-response-bytes", "128");
            assertTrue(backend.configure(config));
            assertEquals(List.of("x".repeat(4096)), backend.executeGremlin("g.V()"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void neptuneWaitsForTheProviderDespiteTheOldLocalDeadline() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/gremlin", exchange -> {
            try {
                Thread.sleep(350);
                byte[] response = Json.string(Map.of(
                        "status", Map.of("code", 200),
                        "result", Map.of("data", List.of("provider-response"))))
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (Backend backend = new NeptuneBackend()) {
            Properties config = config(server);
            config.setProperty("query.timeout-ms", "100");
            assertTrue(backend.configure(config));
            assertEquals(List.of("provider-response"), backend.executeGremlin("g.inject(1)"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void configurationRequiresEndpointTlsAndIamRegion() {
        try (Backend backend = new NeptuneBackend()) {
            assertFalse(backend.configure(new Properties()));
            Properties config = new Properties();
            config.setProperty("namespace.primary-prefix", "sol_n2_");
            config.setProperty("neptune.endpoint", "http://example.invalid/gremlin");
            assertFalse(backend.configure(config));
            config.setProperty("neptune.endpoint", "https://example.invalid/gremlin");
            assertFalse(backend.configure(config));
            config.setProperty("neptune.auth", "none");
            assertTrue(backend.configure(config));
        }
    }

    @Test
    void mcpEndpointRoutesThroughConfiguredNeptuneBackend() throws Exception {
        HttpServer fixture = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fixture.createContext(
                "/gremlin",
                exchange -> {
                    byte[] response =
                            Json.string(
                                            Map.of(
                                                    "status",
                                                    Map.of("code", 200),
                                                    "result",
                                                    Map.of("data", List.of("remote-result"))))
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    exchange.close();
                });
        fixture.start();
        Properties config = config(fixture);
        config.setProperty("mcp.port", "0");
        config.setProperty("mcp.bearer-token", java.util.UUID.randomUUID().toString());
        config.setProperty(
                "root.principals",
                us.solkirkman.jezero.auth.HttpAuthorization.create(config)
                        .principal("Bearer " + config.getProperty("mcp.bearer-token")));
        try (var server = us.solkirkman.jezero.JezeroServer.start(config, BackendLoader.load())) {
            var transport =
                    io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport
                            .builder("http://127.0.0.1:" + server.port())
                            .endpoint("/management/mcp")
                            .requestBuilder(
                                    java.net.http.HttpRequest.newBuilder()
                                            .header(
                                                    "Authorization",
                                                    "Bearer "
                                                            + config.getProperty(
                                                                    "mcp.bearer-token")))
                            .build();
            try (var client = io.modelcontextprotocol.client.McpClient.sync(transport).build()) {
                client.initialize();
                assertEquals(1, client.listTools().tools().size());
                var result =
                        client.callTool(
                                new io.modelcontextprotocol.spec.McpSchema.CallToolRequest(
                                        "execute_gremlin", Map.of("query", "g.V()")));
                assertFalse(Boolean.TRUE.equals(result.isError()));
                assertEquals(
                        Map.of("results", List.of("remote-result")), result.structuredContent());
            }
        } finally {
            fixture.stop(0);
        }
    }

    @Test
    void realManagementMetadataIsSignedAndUnsupportedDdlNeverMutates() throws Exception {
        var reads = new AtomicInteger();
        var writes = new AtomicInteger();
        HttpServer fixture = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fixture.createContext(
                "/",
                exchange -> {
                    assertEquals("GET", exchange.getRequestMethod());
                    reads.incrementAndGet();
                    assertTrue(
                            exchange.getRequestHeaders()
                                    .getFirst("Authorization")
                                    .contains("/test-region-1/neptune-db/aws4_request"));
                    Object payload;
                    if (exchange.getRequestURI().getPath().equals("/status"))
                        payload = Map.of("dbEngineVersion", "fixture-1");
                    else {
                        assertEquals("/pg/statistics/summary", exchange.getRequestURI().getPath());
                        assertEquals("mode=detailed", exchange.getRequestURI().getRawQuery());
                        payload =
                                Map.of(
                                        "payload",
                                        Map.of(
                                                "version",
                                                "v1",
                                                "lastStatisticsComputationTime",
                                                "2026-01-01T00:00:00Z",
                                                "graphSummary",
                                                Map.of(
                                                        "nodeLabels",
                                                        List.of("sol_n2_person", "puppis_c_secret"),
                                                        "nodeProperties",
                                                        List.of(
                                                                Map.of("sol_n2_name", 2),
                                                                Map.of("sol_n2_namespace", 2),
                                                                Map.of("puppis_c_namespace", 7)))));
                    }
                    byte[] bytes = Json.string(payload).getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    exchange.close();
                });
        fixture.start();
        try (var backend = new NeptuneBackend()) {
            var c = config(fixture);
            c.setProperty("neptune.metadata.enabled", "true");
            c.setProperty("neptune.auth", "iam");
            c.setProperty("neptune.region", "test-region-1");
            c.setProperty("neptune.aws.access-key-id", "fixture");
            c.setProperty("neptune.aws.secret-access-key", "fixture-secret");
            assertTrue(backend.configure(c));
            var caps = backend.manageGraph(Map.of("operation", "capabilities"));
            assertTrue(Json.string(caps).contains("fixture-1"));
            var schema = backend.manageGraph(Map.of("operation", "inspect_schema"));
            assertEquals("succeeded", schema.get("status"));
            assertTrue(Json.string(schema).contains("person"));
            assertTrue(Json.string(schema).contains("descriptive"));
            assertFalse(Json.string(schema).contains("puppis_c_secret"));
            assertFalse(Json.string(schema).contains("numNodes"));
            var indexes = backend.manageGraph(Map.of("operation", "inspect_indexes"));
            assertTrue(Json.string(indexes).contains("automatically_managed"));
            assertTrue(Json.string(indexes).contains("unknown"));
            int before = reads.get();
            var ddl =
                    backend.manageGraph(
                            Map.of(
                                    "operation",
                                    "ensure_index",
                                    "operation_id",
                                    "custom",
                                    "index",
                                    Map.of(
                                            "name",
                                            "custom",
                                            "kind",
                                            "composite",
                                            "element",
                                            "vertex",
                                            "keys",
                                            List.of("name"),
                                            "unique",
                                            true)));
            assertEquals("unsupported", ddl.get("status"));
            assertEquals(false, ddl.get("changed"));
            assertEquals(before, reads.get());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            backend.executeGremlin(
                                    "g.addV('should-not-run').iterate();"
                                            + " g.getGraph().openManagement()"));
            assertEquals(before, reads.get());
        } finally {
            fixture.stop(0);
        }
    }

    @Test
    void missingOrFailedSummaryIsUnavailableRatherThanEmptySchema() throws Exception {
        HttpServer fixture = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new AtomicInteger();
        fixture.createContext(
                "/",
                e -> {
                    requests.incrementAndGet();
                    e.sendResponseHeaders(403, -1);
                    e.close();
                });
        fixture.start();
        try (var backend = new NeptuneBackend()) {
            var c = config(fixture);
            assertTrue(backend.configure(c));
            assertEquals(
                    "unavailable",
                    backend.manageGraph(Map.of("operation", "inspect_schema")).get("status"));
            assertEquals(0, requests.get());
            c.setProperty("neptune.metadata.enabled", "true");
            assertTrue(backend.configure(c));
            assertEquals(
                    "unavailable",
                    backend.manageGraph(Map.of("operation", "inspect_schema")).get("status"));
            assertEquals(1, requests.get());
        } finally {
            fixture.stop(0);
        }
    }
}
