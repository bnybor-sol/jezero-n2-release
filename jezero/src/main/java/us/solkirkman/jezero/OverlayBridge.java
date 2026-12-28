/*
 * SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Robyn Kirkman
 */

package us.solkirkman.jezero;

import static us.solkirkman.jezero.bulk.Bulk.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import us.solkirkman.jezero.api.Backend;
import us.solkirkman.jezero.bulk.EndpointGraph;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;

final class OverlayBridge implements AutoCloseable {
    static final String TOOL = "n2_overlay";
    private static final String PRIMARY_PATH = "/n2-overlay/v1/primary";
    private static final String COORDINATOR_PATH = "/n2-overlay/v1/coordinator";
    private static final int MAX_POLICY_BYTES = 262144;

    private HttpServer server;
    private ExecutorService workers;
    private HttpClient client;
    private URI coordinator;
    private String gatewaySecret;
    private Path localGenerationFile;
    private String localNamespace;
    private volatile boolean acceptsEndpointView = true;
    private Set<String> gatewayPrincipals = Set.of();

    OverlayBridge(Properties config, Backend backend, BooleanSupplier resetPending) throws IOException {
        try {
            int coordinatorPort = Configuration.integer(config, "overlay.coordinator-port", 0, 0, 65535);
            if (coordinatorPort != 0) {
                coordinator = URI.create("http://127.0.0.1:" + coordinatorPort + COORDINATOR_PATH);
                localGenerationFile = Configuration.path(config, "overlay.generation-file");
                localNamespace = Configuration.required(config, "namespace.primary-prefix");
                gatewaySecret = secret(config, "overlay.gateway-key-file");
                gatewayPrincipals = principals(config, "overlay.gateway-subjects");
                client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                        .proxy(HttpClient.Builder.NO_PROXY).build();
            }
            int port = Configuration.integer(config, "overlay.primary-port", 0, 0, 65535);
            if (port != 0) {
                var primary = new Primary(config, backend, resetPending);
                server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 8);
                workers = Executors.newVirtualThreadPerTaskExecutor();
                server.setExecutor(workers);
                server.createContext(PRIMARY_PATH, primary::handle);
                server.start();
            }
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    boolean hasGateway() {
        return coordinator != null;
    }

    Set<String> gatewaySubjects() {
        return gatewayPrincipals;
    }

    Map<String, Object> relay(String principal, String session, Map<String, Object> request) {
        if (session == null || !gatewayPrincipals.contains(principal)) return error("AUTHORIZATION_DENIED");
        String operation = text(request, "operation");
        if ("get_state".equals(operation)) fields(request, "operation");
        else if ("set_enabled".equals(operation)) {
            if (request.containsKey("peer")) fields(request, "operation", "enabled", "expected_revision", "peer");
            else fields(request, "operation", "enabled", "expected_revision");
        }
        else return error("INVALID_REQUEST");
        var result = send(m("principal", principal, "session", session, "request", request),
                "set_enabled".equals(operation));
        if ("ok".equals(result.get("status")) && Boolean.TRUE.equals(result.get("enabled")))
            acceptsEndpointView = true;
        return result;
    }

    private Map<String, Object> send(Map<String, Object> payload, boolean changes) {
        try {
            var query = HttpRequest.newBuilder(coordinator)
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + gatewaySecret)
                    .POST(HttpRequest.BodyPublishers.ofString(Json.string(payload))).build();
            var response = client.send(query, HttpResponse.BodyHandlers.ofInputStream());
            try (var body = response.body()) {
                if (response.statusCode() == 200) return Json.object(body);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException ignored) {
            // No connection or an invalid private response establishes no usable view.
        }
        return m("status", "error", "code", "COORDINATOR_UNAVAILABLE", "effects", changes ? "unknown" : "none");
    }

    private static Map<String, Object> error(String code) {
        return m("status", "error", "code", code, "effects", "none");
    }

    private Map<String, Object> graphRead(Map<String, Object> request) {
        return graphRead(request, null);
    }

    private Map<String, Object> graphRead(Map<String, Object> request, String recipientGeneration) {
        var payload = m("graph_view", request);
        if (recipientGeneration != null) payload.put("recipient_generation", recipientGeneration);
        var outcome = send(payload, false);
        if ("COORDINATOR_UNAVAILABLE".equals(outcome.get("code")) && !Thread.currentThread().isInterrupted())
            outcome = send(payload, false);
        if (!"ok".equals(outcome.get("status"))) {
            String code = switch (Objects.toString(outcome.get("code"), "")) {
                case "GRAPH_CHANGED", "GRAPH_BUSY", "WORK_LIMIT", "RESULT_TOO_LARGE" -> text(outcome, "code");
                default -> "GRAPH_UNAVAILABLE";
            };
            fail(code, "The graph view could not be verified");
        }
        return outcome;
    }

    EndpointGraph.View open() {
        if (!acceptsEndpointView) return null;
        var boundary = graphRead(m("operation", "boundary"));
        if (Boolean.FALSE.equals(boundary.get("supported"))) {
            acceptsEndpointView = false;
            return null;
        }
        String revision = text(boundary, "revision");
        String policyVersion = (String) boundary.getOrDefault("policy_version", revision);
        var origins = origins(boundary);
        String localGeneration = origins.isEmpty() ? null : generation();
        String namespace = origins.size() == 1 ? origins.keySet().iterator().next() : null;
        boolean namespacedFeed = boundary.containsKey("origins");
        boolean crossEdges = Boolean.TRUE.equals(boundary.get("cross_edges"));
        boolean pagedRecall = objects(boundary.getOrDefault("records", List.of())).stream()
                .anyMatch(row -> Boolean.TRUE.equals(row.get("boolean_recall_paging")));
        boolean conceptOnlyPaging =
                objects(boundary.getOrDefault("records", List.of())).stream()
                        .anyMatch(row -> Boolean.TRUE.equals(row.get("concept_only_paging")));
        boolean outgoingRecall = objects(boundary.getOrDefault("records", List.of())).stream()
                .anyMatch(row -> Boolean.TRUE.equals(row.get("outgoing_recall_paging")));
        return new EndpointGraph.View() {
            private boolean live;

            @Override public EndpointGraph.View live() {
                live = true;
                return this;
            }

            private boolean sameView(Map<String, Object> result) {
                return live ? policyVersion.equals(result.getOrDefault("policy_version", result.get("revision")))
                        : revision.equals(result.get("revision"));
            }

            private List<Map<String, Object>> readRows(Map<String, Object> request) {
                boolean edgeRead = Set.of("edge", "edges").contains(request.get("operation"));
                var result = graphRead(request, crossEdges && edgeRead ? localGeneration : null);
                if (!sameView(result)) fail("GRAPH_CHANGED", "Graph view changed");
                return objects(result.get("records"));
            }

            @Override public Map<String, Object> reviewChanges(long after, int limit) {
                return reviewChanges(namespace, after, limit);
            }

            @Override public Map<String, Object> reviewChanges(String origin, long after, int limit) {
                if (origin == null || !origins.containsKey(origin))
                    fail("GRAPH_CHANGED", "The review origin is outside the view");
                var request = m("operation", "review_changes", "after", after, "limit", limit);
                if (namespacedFeed) request.put("namespace", origin);
                return readRows(request).getFirst();
            }
            @Override public Map<String,Object> reviewTree(String id,boolean exact) {
                var rows=new java.util.ArrayList<Map<String,Object>>();
                var concepts=new java.util.LinkedHashSet<String>();
                int offset=0;
                while(true) {
                    var page=readRows(m("operation","review_tree","id",id,"exact",exact,"offset",offset)).getFirst();
                    var records=objects(page.get("rows"));
                    rows.addAll(records);
                    for(var row:records) if("concept".equals(row.get("record_type"))) concepts.add(text(row,"id"));
                    if(page.get("next")==null)
                        return m("revision",page.get("revision"),"rows",rows,"concepts",List.copyOf(concepts));
                    int next=((Number)page.get("next")).intValue();
                    if(next<=offset || next!=rows.size()) fail("INTEGRITY","Invalid review continuation");
                    offset=next;
                }
            }
            @Override public String namespace() { return namespace; }
            @Override public String revision() { return revision; }
            @Override public String generation() { return namespace == null ? null : origins.get(namespace); }
            @Override public Map<String, String> origins() { return origins; }
            @Override public boolean crossEdges() { return crossEdges; }
            @Override public String policyVersion() { return policyVersion; }
            @Override public Map<String, Object> node(String id, boolean includeRootText) {
                var rows = readRows(m("operation", "node", "id", id, "include_root_text", includeRootText));
                return rows.isEmpty() ? null : rows.getFirst();
            }
            @Override public Map<String, Object> recallNode(String id) {
                if (!pagedRecall) return node(id, false);
                var rows = readRows(m("operation", "node", "id", id, "include_root_text", false,
                        "boolean_recall", true));
                return rows.isEmpty() ? null : rows.getFirst();
            }
            @Override public Map<String, Object> edge(String id) {
                var rows = readRows(m("operation", "edge", "id", id));
                return rows.isEmpty() ? null : rows.getFirst();
            }
            @Override public List<Map<String, Object>> edges(String id, boolean outgoing) {
                return readRows(m("operation", "edges", "id", id, "outgoing", outgoing));
            }
            @Override public List<Map<String, Object>> recallEdges(String id, boolean outgoing) {
                if (!pagedRecall) return edges(id, outgoing);
                return readRows(m("operation", "edges", "id", id, "outgoing", outgoing, "boolean_recall", true));
            }
            @Override public us.solkirkman.jezero.bulk.BulkGraph.RecallPage recallPage(
                    String id, boolean outgoing, String after, int limit) {
                if (!pagedRecall || outgoing && !outgoingRecall)
                    return us.solkirkman.jezero.bulk.BulkGraph.RecallPage.select(recallEdges(id, outgoing), after, limit);
                var row = readRows(m("operation", "edges", "id", id, "outgoing", outgoing,
                        "boolean_recall",
                                                true,
                                                "after",
                                                after,
                                                "limit",
                                                limit))
                                .getFirst();
                return new us.solkirkman.jezero.bulk.BulkGraph.RecallPage(
                        objects(row.get("edges")), (String) row.get("after"));
            }

            @Override
            public us.solkirkman.jezero.bulk.BulkGraph.RecallPage recallPage(
                    String id, boolean outgoing, String after, int limit, boolean conceptsOnly) {
                if (!conceptsOnly || !conceptOnlyPaging)
                    return recallPage(id, outgoing, after, limit);
                var row =
                        readRows(
                                        m(
                                                "operation",
                                                "edges",
                                                "id",
                                                id,
                                                "outgoing",
                                                outgoing,
                                                "boolean_recall",
                                                true,
                                                "concepts_only",
                                                true, "after", after, "limit", limit)).getFirst();
                return new us.solkirkman.jezero.bulk.BulkGraph.RecallPage(objects(row.get("edges")),
                        (String) row.get("after"));
            }
            @Override public List<Map<String, Object>> find(String property, String value) {
                return readRows(m("operation", "find", "property", property, "value", value));
            }
            @Override public List<String> rootIdsAfter(String after, int limit) {
                return readRows(m("operation", "roots", "after", after, "limit", limit)).stream()
                        .map(row -> text(row, "id")).toList();
            }
            @Override public void verify() {
                if (!sameView(graphRead(m("operation", "boundary")))
                        || (localGeneration != null && !localGeneration.equals(OverlayBridge.this.generation())))
                    fail("GRAPH_CHANGED", "Graph view changed");
            }
        };
    }

    private Map<String, String> origins(Map<String, Object> boundary) {
        if (!Boolean.TRUE.equals(boundary.get("enabled"))) return Map.of();
        var raw = boundary.containsKey("origins") ? obj(boundary.get("origins"))
                : m(text(boundary, "namespace"), text(boundary, "generation"));
        if (raw.isEmpty()) fail("INTEGRITY", "An enabled view has no origin");
        var origins = new TreeMap<String, String>();
        for (String prefix : raw.keySet()) {
            Namespaces.validPrefix(prefix);
            if (prefix.equals(localNamespace)) fail("INTEGRITY", "The overlay includes the receiving namespace");
            origins.put(prefix, text(raw, prefix));
        }
        return Map.copyOf(origins);
    }

    private String generation() {
        try {
            return text(readObject(localGenerationFile, 16384), "reset_id");
        } catch (IOException e) {
            throw new Failure("GRAPH_UNAVAILABLE", "The local graph identity could not be verified");
        }
    }

    static Map<String, Object> schema() {
        return m("oneOf", List.of(operation("get_state", m()),
                operation("set_enabled", m("enabled", m("type", "boolean"),
                        "expected_revision", m("type", "string", "minLength", 1),
                        "peer", m("type", "string", "minLength", 1)), "enabled", "expected_revision")));
    }

    private static Map<String, Object> operation(String operation, Map<String, Object> fields, String... required) {
        fields.put("operation", Map.of("const", operation));
        var names = new java.util.ArrayList<>(List.of(required));
        names.add("operation");
        return object(fields, names.toArray(String[]::new));
    }

    private static Map<String, Object> object(Map<String, Object> fields, String... required) {
        return m("type", "object", "properties", fields, "required", List.of(required),
                "additionalProperties", false);
    }

    static boolean configured(Properties config) {
        return config.containsKey("overlay.primary-port") || config.containsKey("overlay.coordinator-port");
    }

    private static String secret(Properties config, String key) throws IOException {
        String secret = new String(read(Configuration.path(config, key), 256), StandardCharsets.UTF_8).strip();
        if (!secret.matches("[A-Za-z0-9_-]{43,128}"))
            throw new IllegalArgumentException("Invalid overlay service key");
        return secret;
    }

    private static Set<String> principals(Properties config, String name) {
        var subjects = Set.of(Configuration.required(config, name).split(",", -1));
        if (subjects.stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("Overlay access requires exact nonempty subjects");
        return subjects;
    }

    private static byte[] read(Path path, int bound) throws IOException {
        try (var in = Files.newInputStream(path)) {
            byte[] bytes = in.readNBytes(bound + 1);
            if (bytes.length > bound) throw new IOException("Overlay metadata exceeds bound");
            return bytes;
        }
    }

    private static Map<String, Object> readObject(Path path, int bound) throws IOException {
        return Json.object(new String(read(path, bound), StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        if (server != null) server.stop(1);
        if (workers != null) {
            workers.shutdown();
            boolean interrupted = false;
            while (!workers.isTerminated()) {
                try {
                    workers.awaitTermination(1, java.util.concurrent.TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private record Scope(String revision, Set<String> ids, boolean transitive) {}

    private static final class Primary {
        private final Backend backend;
        private final BooleanSupplier resetPending;
        private final String graphId, namespace, recipientGraph, recipientNamespace, key;
        private final Set<String> localSubjects;
        private final Path generationFile, exportFile;
        private final String instance = java.util.UUID.randomUUID().toString();

        Primary(Properties config, Backend backend, BooleanSupplier resetPending) throws IOException {
            this.backend = backend;
            this.resetPending = resetPending;
            graphId = Configuration.required(config, "overlay.graph-id");
            namespace = Configuration.required(config, "namespace.primary-prefix");
            recipientGraph = config.getProperty("overlay.export-recipient-graph");
            recipientNamespace = config.getProperty("overlay.export-recipient-namespace");
            if ((recipientGraph == null) != (recipientNamespace == null)
                    || graphId.equals(recipientGraph) || namespace.equals(recipientNamespace))
                throw new IllegalArgumentException("Overlay recipient pins require a distinct graph and namespace");
            key = secret(config, "overlay.primary-key-file");
            localSubjects = principals(config, "overlay.local-subjects");
            generationFile = Configuration.path(config, "overlay.generation-file");
            exportFile = Configuration.path(config, "overlay.export-file");
        }

        private Scope scope(Map<String, Object> envelope) throws IOException {
            String subject = text(envelope, "principal");
            String recipient = text(envelope, "recipient_graph");
            String prefix = text(envelope, "recipient_namespace");
            if (graphId.equals(recipient) && namespace.equals(prefix) && localSubjects.contains(subject))
                return new Scope("local", null, false);
            if (graphId.equals(recipient) || namespace.equals(prefix)
                    || recipientGraph != null && (!recipientGraph.equals(recipient) || !recipientNamespace.equals(prefix)))
                throw new SecurityException();
            var policy = readObject(exportFile, MAX_POLICY_BYTES);
            var grant = policy;
            if (policy.containsKey("grants")) {
                fields(policy, "revision", "grants");
                var matching = objects(policy.get("grants")).stream().filter(candidate ->
                        recipient.equals(candidate.get("graph_id")) && prefix.equals(candidate.get("namespace"))).toList();
                if (matching.size() != 1) throw new SecurityException();
                grant = matching.getFirst();
            }
            var required = new HashSet<>(Set.of("enabled", "graph_id", "namespace", "subjects", "ids", "all_records"));
            if (grant == policy) required.add("revision");
            if (!grant.keySet().containsAll(required)
                    || grant.keySet().stream().anyMatch(k -> !required.contains(k) && !k.equals("transitive")))
                throw new SecurityException();
            if (!Boolean.TRUE.equals(grant.get("enabled")) || !recipient.equals(grant.get("graph_id"))
                    || !prefix.equals(grant.get("namespace")) || !list(grant.get("subjects")).contains(subject))
                throw new SecurityException();
            String revision = text(policy, "revision");
            // Fence the actual selected grant and the owner-controlled policy revision.
            String identity = Namespaces.digest(namespace, Json.string(grant).getBytes(StandardCharsets.UTF_8));
            boolean transitive = Boolean.TRUE.equals(grant.get("transitive"));
            if (Boolean.TRUE.equals(grant.get("all_records"))) return new Scope(revision + ":" + identity, null, transitive);
            var ids = new HashSet<String>();
            for (Object id : list(grant.get("ids"))) {
                if (!(id instanceof String s) || !Namespaces.hashId(s) || !namespace.equals(Namespaces.owner(s)))
                    throw new IllegalArgumentException("Invalid export ID");
                ids.add((String) id);
            }
            return new Scope(revision + ":" + identity, Set.copyOf(ids), transitive);
        }

        void handle(HttpExchange http) throws IOException {
            try (http) {
                if (!PRIMARY_PATH.equals(http.getRequestURI().toString())
                        || !"POST".equals(http.getRequestMethod())) {
                    http.sendResponseHeaders(404, -1);
                    return;
                }
                String auth = http.getRequestHeaders().getFirst("Authorization");
                if (!MessageDigest.isEqual(("Bearer " + key).getBytes(StandardCharsets.UTF_8),
                        Objects.toString(auth, "").getBytes(StandardCharsets.UTF_8))) {
                    http.sendResponseHeaders(401, -1);
                    return;
                }
                Map<String, Object> result;
                try {
                    var env = Json.object(http.getRequestBody());
                    var fields = new HashSet<>(Set.of("principal", "recipient_graph", "recipient_namespace", "request", "endpoint"));
                    if (env.containsKey("forwarded")) fields.add("forwarded");
                    if (env.containsKey("endpoint_generations")) fields.add("endpoint_generations");
                    fields(env, fields.toArray(String[]::new));
                    if (resetPending.getAsBoolean()) throw new IOException("Reset pending");
                    var scope = scope(env);
                    if (!Boolean.TRUE.equals(env.get("endpoint")) || scope.ids() != null)
                        throw new SecurityException();
                    if (Boolean.TRUE.equals(env.get("forwarded")) && !scope.transitive())
                        fail("FORWARDING_DENIED", "This origin authorizes direct exports only");
                    var marker = readObject(generationFile, 16384);
                    String generation = text(marker, "reset_id");
                    var request = new java.util.LinkedHashMap<>(obj(env.get("request")));
                    if (request.containsKey("endpoint_generations"))
                        fail("INVALID_REQUEST", "The coordinator supplies endpoint generations");
                    if (env.containsKey("endpoint_generations"))
                        request.put("endpoint_generations", env.get("endpoint_generations"));
                    if ("authorization".equals(request.get("operation"))) {
                        fields(request, "operation");
                        result = m("revision", "authorization", "records", List.of());
                    } else result = backend.overlayRead(request, scope.ids());
                    if (resetPending.getAsBoolean()
                            || !generation.equals(readObject(generationFile, 16384).get("reset_id"))
                            || !scope.equals(scope(env))) {
                        result = error("GRAPH_CHANGED");
                    } else {
                        result = m("status", "ok", "graph_id", graphId, "namespace", namespace,
                                "generation", generation, "instance", instance, "export_revision", scope.revision(),
                                "revision", result.get("revision"), "records", result.get("records"));
                    }
                } catch (SecurityException e) {
                    result = error("EXPORT_DENIED");
                } catch (IOException e) {
                    result = error("PRIMARY_UNAVAILABLE");
                } catch (Failure e) {
                    result = switch (e.code) {
                        case "GRAPH_CHANGED", "GRAPH_BUSY", "WORK_LIMIT", "DEPTH_LIMIT", "INVALID_REQUEST", "FORWARDING_DENIED" ->
                                error(e.code);
                        default -> error("PRIMARY_READ_FAILED");
                    };
                } catch (IllegalArgumentException e) {
                    result = error("INVALID_REQUEST");
                } catch (RuntimeException e) {
                    result = error("PRIMARY_READ_FAILED");
                }
                byte[] body = Json.string(result).getBytes(StandardCharsets.UTF_8);
                http.getResponseHeaders().set("Content-Type", "application/json");
                http.getResponseHeaders().set("Cache-Control", "no-store");
                http.sendResponseHeaders(200, body.length);
                http.getResponseBody().write(body);
            }
        }
    }
}
