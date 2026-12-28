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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.api.*;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

class ManagementTest {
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
        var c = new Properties();
        c.setProperty("namespace.primary-prefix", "sol_n2_");
        c.setProperty(Configuration.DIRECTORY, directory.toString());
        c.setProperty("janusgraph.storage.directory", "data");
        c.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        c.setProperty("janusgraph.query.force-index", "true");
        return c;
    }

    static String physicalName(String value) {
        return value.startsWith("sol_n2_") ? value : "sol_n2_" + value;
    }

    static Map<String, Object> physicalRequest(Map<String, Object> input) {
        var r = new LinkedHashMap<>(input);
        if (r.get("schema") instanceof Map<?, ?>) {
            var schema = new LinkedHashMap<String, Object>();
            ((Map<String, Object>) r.get("schema"))
                    .forEach(
                            (k, v) ->
                                    schema.put(
                                            k,
                                            ((List<Map<String, Object>>) v)
                                                    .stream()
                                                            .map(
                                                                    d -> {
                                                                        var x =
                                                                                new LinkedHashMap<>(
                                                                                        d);
                                                                        x.put(
                                                                                "name",
                                                                                physicalName(
                                                                                        (String)
                                                                                                x
                                                                                                        .get(
                                                                                                                "name")));
                                                                        return x;
                                                                    })
                                                            .toList()));
            r.put("schema", schema);
        }
        if (r.get("index") instanceof Map<?, ?>) {
            var x = new LinkedHashMap<>((Map<String, Object>) r.get("index"));
            x.put("name", physicalName((String) x.get("name")));
            x.put(
                    "keys",
                    ((List<String>) x.get("keys"))
                            .stream().map(ManagementTest::physicalName).toList());
            for (String k : List.of("label", "relation"))
                if (x.containsKey(k)) x.put(k, physicalName((String) x.get(k)));
            r.put("index", x);
        }
        for (String k : List.of("name", "relation"))
            if (r.containsKey(k)) r.put(k, physicalName((String) r.get(k)));
        return r;
    }

    static Map<String, Object> request(String operation, String id, String field, Object value) {
        return Map.of("operation", operation, "operation_id", id, field, value);
    }

    static Map<String, Object> finish(Backend b, Map<String, Object> request) throws Exception {
        Map<String, Object> r;
        try {
            r = b.manageGraph(physicalRequest(request));
        } catch (IllegalArgumentException e) {
            return Map.of("status", "conflict", "changed", false, "reason", e.getMessage());
        }
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (List.of("accepted", "running").contains(r.get("status"))
                && System.nanoTime() < until) {
            Thread.sleep(50);
            r =
                    b.manageGraph(
                            Map.of(
                                    "operation",
                                    "get_operation",
                                    "operation_id",
                                    request.get("operation_id")));
        }
        return r;
    }

    static Map<String, Object> succeed(Backend b, Map<String, Object> request) throws Exception {
        var r = finish(b, request);
        assertEquals("succeeded", r.get("status"), Json.string(r));
        return r;
    }

    static Map<String, Object> schema() {
        return Map.of(
                "vertices",
                List.of(Map.of("name", "person")),
                "edges",
                List.of(Map.of("name", "knows", "multiplicity", "MULTI")),
                "properties",
                List.of(
                        Map.of("name", "name", "type", "string", "cardinality", "SINGLE"),
                        Map.of("name", "tag", "type", "string", "cardinality", "SET"),
                        Map.of("name", "rank", "type", "integer", "cardinality", "SINGLE")));
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> indexes(Backend b) {
        return (List<Map<String, Object>>)
                ((Map<?, ?>) b.manageGraph(Map.of("operation", "inspect_indexes")).get("data"))
                        .get("indexes");
    }

    static Map<String, Object> index(Backend b, String name) {
        return indexes(b).stream()
                .filter(i -> physicalName(name).equals(i.get("name")))
                .findFirst()
                .orElseThrow();
    }

    static Map<String, Object> lifecycle(
            Backend b, String name, String relation, String action, String id) throws Exception {
        var i = index(b, name);
        var r = new LinkedHashMap<String, Object>();
        r.put("operation", "maintain_index");
        r.put("operation_id", id);
        r.put("name", name);
        r.put("action", action);
        r.put("expect", Map.of("fingerprint", i.get("fingerprint"), "states", i.get("states")));
        if (relation != null) r.put("relation", relation);
        return succeed(b, r);
    }

    @Test
    void schemaCompositeExistingDataReindexReplayAndPersistence() throws Exception {
        var c = config();
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            assertEquals(
                    "janusgraph",
                    b.manageGraph(Map.of("operation", "capabilities")).get("backend"));
            var s = request("ensure_schema", "schema1", "schema", schema());
            succeed(b, s);
            assertEquals(
                    false,
                    succeed(b, request("ensure_schema", "schema2", "schema", schema()))
                            .get("changed"));
            assertEquals(
                    "conflict",
                    finish(
                                    b,
                                    request(
                                            "ensure_schema",
                                            "schema3",
                                            "schema",
                                            Map.of(
                                                    "vertices",
                                                    List.of(Map.of("name", "must_not_exist")),
                                                    "properties",
                                                    List.of(
                                                            Map.of(
                                                                    "name",
                                                                    "name",
                                                                    "type",
                                                                    "long",
                                                                    "cardinality",
                                                                    "SINGLE")))))
                            .get("status"));
            assertFalse(
                    Json.string(b.manageGraph(Map.of("operation", "inspect_schema")))
                            .contains("must_not_exist"));
            assertEquals(
                    "conflict",
                    finish(
                                    b,
                                    request(
                                            "ensure_schema",
                                            "reserved",
                                            "schema",
                                            Map.of(
                                                    "vertices",
                                                    List.of(Map.of("name", "also_must_not_exist")),
                                                    "properties",
                                                    List.of(
                                                            Map.of(
                                                                    "name",
                                                                    "~key",
                                                                    "type",
                                                                    "string",
                                                                    "cardinality",
                                                                    "SINGLE")))))
                            .get("status"));
            assertFalse(
                    Json.string(b.manageGraph(Map.of("operation", "inspect_schema")))
                            .contains("also_must_not_exist"));
            b.executeGremlin(
                    "g.addV('sol_n2_person').property('sol_n2_identity_key','fixture-1').property('sol_n2_name','before').property(Cardinality.set,'sol_n2_tag','a').property(Cardinality.set,'sol_n2_tag','b').iterate()");
            var idx =
                    Map.of(
                            "name",
                            "byName",
                            "kind",
                            "composite",
                            "element",
                            "vertex",
                            "keys",
                            List.of("name"),
                            "unique",
                            false);
            var ensure = request("ensure_index", "index1", "index", idx);
            succeed(b, ensure);
            assertEquals(List.of("ENABLED"), index(b, "byName").get("states"));
            assertEquals(
                    1, EmbeddedBackendTest.count(b, "g.V().has('sol_n2_name','before').count()"));
            assertEquals(
                    2,
                    EmbeddedBackendTest.count(
                            b, "g.V().has('sol_n2_name','before').values('sol_n2_tag').count()"));
            assertEquals("succeeded", finish(b, ensure).get("status"));
            assertEquals(
                    1,
                    indexes(b).stream().filter(i -> i.get("name").equals("sol_n2_byName")).count());
            assertEquals(
                    "conflict",
                    finish(
                                    b,
                                    request(
                                            "ensure_index",
                                            "index1",
                                            "index",
                                            Map.of(
                                                    "name",
                                                    "different",
                                                    "kind",
                                                    "composite",
                                                    "element",
                                                    "vertex",
                                                    "keys",
                                                    List.of("name"),
                                                    "unique",
                                                    false)))
                            .get("status"));
            lifecycle(b, "byName", null, "disable", "disable1");
            lifecycle(b, "byName", null, "reindex", "reindex1");
            assertEquals(
                    1, EmbeddedBackendTest.count(b, "g.V().has('sol_n2_name','before').count()"));
            assertEquals(
                    "conflict",
                    finish(
                                    b,
                                    Map.of(
                                            "operation",
                                            "maintain_index",
                                            "operation_id",
                                            "stale",
                                            "name",
                                            "byName",
                                            "action",
                                            "remove",
                                            "expect",
                                            Map.of(
                                                    "fingerprint",
                                                    "wrong",
                                                    "states",
                                                    List.of("ENABLED"))))
                            .get("status"));
            lifecycle(b, "byName", null, "remove", "remove1");
            assertFalse(indexes(b).stream().anyMatch(i -> i.get("name").equals("sol_n2_byName")));
        }
        c.setProperty("janusgraph.query.force-index", "false");
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            assertEquals(
                    1, EmbeddedBackendTest.count(b, "g.V().has('sol_n2_name','before').count()"));
            assertEquals(
                    "succeeded",
                    b.manageGraph(Map.of("operation", "get_operation", "operation_id", "remove1"))
                            .get("status"));
        }
    }

    @Test
    void relationIndexesMixedPrerequisiteAndNativeUniqueness() throws Exception {
        var c = config();
        c.setProperty("janusgraph.query.force-index", "false");
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            succeed(b, request("ensure_schema", "s", "schema", schema()));
            var unique =
                    Map.of(
                            "name",
                            "uniqueName",
                            "kind",
                            "composite",
                            "element",
                            "vertex",
                            "keys",
                            List.of("name"),
                            "unique",
                            true);
            succeed(b, request("ensure_index", "u", "index", unique));
            assertEquals("LOCK", index(b, "uniqueName").get("consistency"));
            var jobs = Executors.newFixedThreadPool(2);
            try {
                var writes = new ArrayList<Future<Boolean>>();
                for (int i = 0; i < 2; i++)
                    writes.add(
                            jobs.submit(
                                    () -> {
                                        try {
                                            b.executeGremlin(
                                                    "g.addV('sol_n2_person').property('sol_n2_identity_key','fixture-2').property('sol_n2_name','duplicate').iterate()");
                                            return true;
                                        } catch (RuntimeException e) {
                                            return false;
                                        }
                                    }));
                assertEquals(
                        1,
                        writes.stream()
                                .filter(
                                        f -> {
                                            try {
                                                return f.get();
                                            } catch (Exception e) {
                                                throw new RuntimeException(e);
                                            }
                                        })
                                .count());
            } finally {
                jobs.shutdown();
            }
            var relation =
                    Map.of(
                            "name",
                            "knowsByRank",
                            "kind",
                            "relation",
                            "element",
                            "edge",
                            "relation",
                            "knows",
                            "keys",
                            List.of("rank"),
                            "unique",
                            false,
                            "direction",
                            "BOTH",
                            "order",
                            "desc");
            succeed(b, request("ensure_index", "r", "index", relation));
            assertEquals(List.of("ENABLED"), index(b, "knowsByRank").get("states"));
            lifecycle(b, "knowsByRank", "knows", "disable", "rd");
            lifecycle(b, "knowsByRank", "knows", "reindex", "rr");
            lifecycle(b, "knowsByRank", "knows", "remove", "rx");
            var mixed =
                    Map.of(
                            "name",
                            "search",
                            "kind",
                            "mixed",
                            "element",
                            "vertex",
                            "keys",
                            List.of("name"),
                            "unique",
                            false,
                            "backend",
                            "unconfigured");
            assertEquals(
                    "unavailable",
                    finish(b, request("ensure_index", "mixed", "index", mixed)).get("status"));
            assertFalse(indexes(b).stream().anyMatch(i -> i.get("name").equals("search")));
        }
    }

    @Test
    void queryEscapesAreRejectedBeforeAnySideEffect() throws Exception {
        var c = config();
        c.setProperty("janusgraph.query.force-index", "false");
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            for (String attack :
                    List.of(
                            "g.getGraph().openManagement().printSchema()",
                            "g.getGraph().getClass().getName()",
                            "graph.openManagement()",
                            "x=g.V();x",
                            "import java.io.File;g.V()",
                            "g.V().map{it.get()}",
                            "g.V().map(__.constant(System.class))",
                            "g.io('/tmp/file').read()",
                            "g.call('anything')",
                            "g.withStrategies(ReadOnlyStrategy).V()",
                            "g.V().with('x',1)",
                            "g.V().filter{true}",
                            "g.V().map{new File('/tmp/x')}",
                            "g.V().toString()",
                            "g.tx().commit()",
                            "g.V().map(__.constant(1)).iterate();Runtime.getRuntime().exec('true')")) {
                assertThrows(
                        RuntimeException.class,
                        () -> b.executeGremlin("g.addV('sol_n2_must_not_run').property('sol_n2_identity_key','fixture-3').iterate();" + attack),
                        attack);
                assertEquals(
                        0,
                        EmbeddedBackendTest.count(
                                b, "g.V().hasLabel('sol_n2_must_not_run').count()"));
            }
            b.executeGremlin(
                    "g.addV('sol_n2_person').property('sol_n2_identity_key','fixture-4').property('sol_n2_name','a').iterate();g.addV('sol_n2_person').property('sol_n2_identity_key','fixture-5').property('sol_n2_name','b').iterate()");
            b.executeGremlin(
                    "g.V().has('sol_n2_name','a').addE('sol_n2_knows').property('sol_n2_identity_key','fixture-6').to(__.V().has('sol_n2_name','b')).property('sol_n2_rank',3).iterate()");
            assertEquals(
                    1,
                    EmbeddedBackendTest.count(
                            b,
                            "g.V().has('sol_n2_name',within('a','c')).out('sol_n2_knows').count()"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> b.manageGraph(Map.of("operation", "capabilities", "extra", true)));
        }
    }

    @Test
    void crashEvidenceDoesNotReplayAnUnknownNativeOutcome() throws Exception {
        var c = config();
        String id = "crash-case";
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            succeed(b, request("ensure_schema", id, "schema", schema()));
        }
        Path journal = Path.of(directory.resolve("data") + ".management");
        try (var files = Files.list(journal)) {
            for (Path path : files.filter(p -> p.toString().endsWith(".json")).toList()) {
                var e = Json.object(Files.readString(path));
                if (!id.equals(e.get("operation_id"))) continue;
                e.put("state", "running");
                Files.writeString(path, Json.string(e));
            }
        }
        try (var b = BackendLoader.load()) {
            assertTrue(b.configure(c));
            assertEquals(
                    "outcome_unknown",
                    b.manageGraph(Map.of("operation", "get_operation", "operation_id", id))
                            .get("status"));
            assertEquals(
                    "outcome_unknown",
                    b.manageGraph(physicalRequest(request("ensure_schema", id, "schema", schema())))
                            .get("status"));
            assertTrue(
                    Json.string(b.manageGraph(Map.of("operation", "inspect_schema")))
                            .contains("person"));
        }
    }
}
