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

package us.solkirkman.jezero.integration;

import static org.junit.jupiter.api.Assertions.*;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.JezeroServer;
import us.solkirkman.jezero.api.Backend;
import us.solkirkman.jezero.api.BackendLoader;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.net.http.HttpRequest;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

class EmbeddedBackendTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir Path directory;

    Properties config() {
        Properties config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("janusgraph.storage.directory", "database");
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("query.timeout-ms", "30000");
        return config;
    }

    static long count(Backend backend, String query) {
        Object value = backend.executeGremlin(query).getFirst();
        if (value instanceof Map<?, ?> map) value = map.get("@value");
        return ((Number) value).longValue();
    }

    @Test
    @org.junit.jupiter.api.Timeout(45)
    void nestedIngestionPersistsItsCompleteResultOnBerkeleyDB() throws Exception {
        var config = config();
        config.setProperty("bulk.enabled", "true");
        config.setProperty("bulk.bootstrap-schema", "true");
        String body = "BerkeleyDB nested fixture with original whitespace  ";
        var request = us.solkirkman.jezero.bulk.Bulk.m("batch_id", "nested-berkeleyje", "language", "en",
                "roots", List.of(Map.of("ref", "root", "text", body, "is", "berkeley fixture", "parts",
                        List.of(Map.of("quote", "original whitespace", "also", List.of("verbatim spacing"))))));
        String tool = us.solkirkman.jezero.bulk.Bulk.INGEST;
        var status = Map.<String, Object>of("batch_id", "nested-berkeleyje", "status", true);
        try (Backend backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            assertEquals("accepted", backend.dataOperation(tool, request, "owner").get("status"));
            Map<String, Object> result;
            do {
                Thread.sleep(20);
                result = backend.dataOperation(tool, status, "owner");
            } while ("in_progress".equals(result.get("status")));
            assertNestedSuccess(result);
        }
        try (Backend backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            var result = backend.dataOperation(tool, status, "owner");
            assertNestedSuccess(result);
            String id = us.solkirkman.jezero.bulk.Bulk.text(
                    us.solkirkman.jezero.bulk.Bulk.objects(result.get("results")).getFirst(), "source_id");
            assertEquals(List.of(body), backend.executeGremlin("g.V().has('sol_n2_node_id','" + id + "').values('sol_n2_node_content')"));
        }
    }

    private static void assertNestedSuccess(Map<String, Object> batch) {
        assertEquals("complete", batch.get("status"), Json.string(batch));
        var row = us.solkirkman.jezero.bulk.Bulk.objects(batch.get("results")).getFirst();
        var result = us.solkirkman.jezero.bulk.Bulk.obj(row.get("result"));
        assertEquals("complete", result.get("status"), Json.string(result));
        assertEquals(2, ((Number) result.get("completed_assignments")).intValue());
    }

    @Test
    void emptyPrototypeProofChecksNativeIndexesAndRejectsExistingData() {
        var config = config();
        config.setProperty("bulk.enabled", "true");
        config.setProperty("bulk.bootstrap-schema", "true");
        try (Backend backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            assertEquals(Map.of("semantic_vertices", 0, "edges", 0,
                    "indexes_ready", true, "internal_vertices", 2), backend.verifyEmptyPrototype());
            backend.executeGremlin("g.addV('sol_n2_item').property('sol_n2_identity_key','fixture').iterate()");
            assertThrows(IllegalStateException.class, backend::verifyEmptyPrototype);
        }
    }

    @Test
    void writesRollsBackSerializesEdgesAndPersistsAfterReopen() {
        Properties config = config();
        try (Backend backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            assertEquals(
                    List.of("hotdog"),
                    backend.executeGremlin(
                            "g.addV('sol_n2_item').property('sol_n2_identity_key','fixture-1').property('sol_n2_name','hotdog').values('sol_n2_name')"));
            assertThrows(
                    RuntimeException.class,
                    () ->
                            backend.executeGremlin(
                                    "g.addV('sol_n2_rollback').property('sol_n2_identity_key','fixture-2').iterate(); throw new"
                                            + " IllegalArgumentException('expected')"));
            assertEquals(0, count(backend, "g.V().hasLabel('sol_n2_rollback').count()"));
            backend.executeGremlin(
                    "g.addV('sol_n2_other').property('sol_n2_identity_key','fixture-3').iterate();g.V().has('sol_n2_name','hotdog').addE('sol_n2_links').property('sol_n2_identity_key','fixture-4').to(__.V().hasLabel('sol_n2_other'))");
            assertTrue(Json.string(backend.executeGremlin("g.E()")).contains("links"));
        }
        try (Backend reopened = BackendLoader.load()) {
            assertTrue(reopened.configure(config));
            assertEquals(1, count(reopened, "g.V().has('sol_n2_name','hotdog').count()"));
            assertEquals(1, count(reopened, "g.E().count()"));
        }
    }

    @Test
    void rawIdentityKeysAreImmutableAndPhysicalDuplicatesAreRejected() {
        var ns = Namespaces.current();
        String query = "g.addV('sol_n2_item').property('sol_n2_identity_key','key:🩷')"
                + ".values('sol_n2_node_id')";
        String id = us.solkirkman.jezero.bulk.TypedIds.rawVertex(ns.primary, "item", "key:🩷");
        try (Backend backend = BackendLoader.load()) {
            assertTrue(backend.configure(config()));
            assertEquals(List.of(id), backend.executeGremlin(query));
            assertThrows(RuntimeException.class, () -> backend.executeGremlin(query));
            assertThrows(RuntimeException.class,
                    () -> backend.executeGremlin("g.addV('sol_n2_item').iterate()"));
            assertThrows(RuntimeException.class, () -> backend.executeGremlin(
                    "g.addV('sol_n2_other').property('sol_n2_identity_key','another')"
                    + ".property('sol_n2_node_id','sol_n2_00000000-0000-0000-0000-000000000000').iterate()"));
            assertThrows(RuntimeException.class, () -> backend.executeGremlin(
                    "g.V().properties('sol_n2_identity_key').drop()"));
            assertEquals(1, count(backend, "g.V().count()"));
            assertEquals(List.of(id), backend.executeGremlin("g.V().values('sol_n2_node_id')"));
        }
    }

    @Test
    void actualMcpToolWritesAndReadsTheEmbeddedGraph() throws Exception {
        Properties config = config();
        config.setProperty("mcp.port", "0");
        config.setProperty("mcp.bearer-token", UUID.randomUUID().toString());
        config.setProperty(
                "root.principals",
                us.solkirkman.jezero.auth.HttpAuthorization.create(config)
                        .principal("Bearer " + config.getProperty("mcp.bearer-token")));
        try (var server = JezeroServer.start(config, BackendLoader.load())) {
            var transport =
                    HttpClientStreamableHttpTransport.builder("http://127.0.0.1:" + server.port())
                            .endpoint("/management/mcp")
                            .requestBuilder(
                                    HttpRequest.newBuilder()
                                            .header(
                                                    "Authorization",
                                                    "Bearer "
                                                            + config.getProperty(
                                                                    "mcp.bearer-token")))
                            .build();
            try (var client =
                    McpClient.sync(transport).requestTimeout(Duration.ofSeconds(45)).build()) {
                client.initialize();
                assertEquals(1, client.listTools().tools().size());
                var write =
                        client.callTool(
                                new McpSchema.CallToolRequest(
                                        "execute_gremlin",
                                        Map.of(
                                                "query",
                                                "g.addV('sol_n2_mcp').property('sol_n2_identity_key','fixture-10').property('sol_n2_name','example').values('sol_n2_name')")));
                assertFalse(Boolean.TRUE.equals(write.isError()), Json.string(write));
                assertTrue(Json.string(write.structuredContent()).contains("example"));
                var read =
                        client.callTool(
                                new McpSchema.CallToolRequest(
                                        "execute_gremlin",
                                        Map.of(
                                                "query",
                                                "g.V().hasLabel('sol_n2_mcp').values('sol_n2_name')")));
                assertFalse(Boolean.TRUE.equals(read.isError()), Json.string(read));
                assertTrue(Json.string(read.structuredContent()).contains("example"));
            }
        }
    }

    @Test
    void stdioCliKeepsOrdinaryScriptOutputOffProtocolStdout() throws Exception {
        Properties config = config();
        config.setProperty("mcp.transport", "stdio");
        config.setProperty("root.principals", "stdio");
        Path file = directory.resolve("stdio.properties");
        try (var writer = java.nio.file.Files.newBufferedWriter(file)) {
            config.store(writer, "test configuration");
        }
        var parameters =
                io.modelcontextprotocol.client.transport.ServerParameters.builder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString())
                        .args(
                                "-cp",
                                System.getProperty("java.class.path"),
                                "us.solkirkman.jezero.JezeroN2",
                                "--config",
                                file.toString())
                        .build();
        var transport =
                new io.modelcontextprotocol.client.transport.StdioClientTransport(
                        parameters, Json.MAPPER);
        var errors = new java.util.concurrent.CopyOnWriteArrayList<String>();
        transport.setStdErrorHandler(errors::add);
        try (var client =
                McpClient.sync(transport).requestTimeout(Duration.ofSeconds(45)).build()) {
            client.initialize();
            var tools = client.listTools().tools();
            assertEquals(Set.of("execute_gremlin", "manage_graph", "ingest_source_trees", "insert_source_trees",
                    "bind_source_concepts", "get_source_concept_paths", "get_source_results",
                    "lookup_search_terms", "assert_concept_synonym", "get_source_metadata"),
                    tools.stream().map(McpSchema.Tool::name).collect(Collectors.toSet()));
            assertNotNull(tools.stream().filter(t -> "get_source_results".equals(t.name()))
                    .findFirst().orElseThrow().outputSchema());
            var result =
                    client.callTool(
                            new McpSchema.CallToolRequest(
                                    "execute_gremlin",
                                    Map.of(
                                            "query",
                                            "System.out.println('ordinary-script-output');"
                                                    + " g.V().count()")));
            assertTrue(Boolean.TRUE.equals(result.isError()), Json.string(result));
            assertFalse(errors.stream().anyMatch(line -> line.equals("ordinary-script-output")));
        }
    }
}
