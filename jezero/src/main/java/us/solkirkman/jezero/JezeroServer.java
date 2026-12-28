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

import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;

import org.eclipse.jetty.ee10.servlet.FilterHolder;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;

import us.solkirkman.jezero.api.Backend;
import us.solkirkman.jezero.auth.HttpAuthorization;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.bulk.WriteProvenance;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.NamespaceProfiles;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.DatabaseReset;
import us.solkirkman.jezero.bulk.SemanticMaintenance;
import us.solkirkman.jezero.bulk.SourceMetadata;
import us.solkirkman.jezero.management.ManagementRequest;
import us.solkirkman.jezero.management.PrincipalEquivalence;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public final class JezeroServer implements AutoCloseable {
    private final Backend backend;
    private final DatabaseReset databaseReset;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private McpSyncServer mcp;
    private McpSyncServer managementMcp;
    private McpSyncServer overlayMcp;
    private Server http;
    private ServerConnector connector;
    private HttpAuthorization authorization;
    private OverlayBridge overlay;
    private PrincipalEquivalence principalEquivalence;
    private String principalNamespace;
    private final OutputStream protocolOutput;

    private JezeroServer(Backend backend, OutputStream protocolOutput, DatabaseReset databaseReset) {
        this.backend = backend;
        this.protocolOutput = protocolOutput;
        this.databaseReset = databaseReset;
    }

    public static JezeroServer start(Properties config, Backend backend) throws Exception {
        return start(config, backend, System.out);
    }

    static JezeroServer start(Properties config, Backend backend, OutputStream protocolOutput)
            throws Exception {
        return start(config, backend, protocolOutput, null);
    }

    static JezeroServer start(
            Properties config,
            Backend backend,
            OutputStream protocolOutput,
            HttpAuthorization httpAuthorization)
            throws Exception {
        return start(config, backend, protocolOutput, httpAuthorization, null);
    }

    static JezeroServer start(Properties config, Backend backend, OutputStream protocolOutput,
                              HttpAuthorization httpAuthorization, DatabaseReset databaseReset)
            throws Exception {
        JezeroServer server = new JezeroServer(backend, protocolOutput, databaseReset);
        try {
            String transport = Configuration.text(config, "mcp.transport", "http");
            if (!transport.equals("http") && !transport.equals("stdio")) {
                throw new IllegalArgumentException("mcp.transport must be http or stdio");
            }
            if (transport.equals("http")) {
                server.authorization =
                        httpAuthorization != null
                                ? httpAuthorization
                                : HttpAuthorization.create(config);
                if (server.authorization.oauth()) {
                    server.principalEquivalence = new PrincipalEquivalence(config);
                    server.principalNamespace = Configuration.required(config, "namespace.primary-prefix");
                }
            }
            if (transport.equals("http") && OverlayBridge.configured(config)) {
                if (!server.authorization.oauth())
                    throw new IllegalArgumentException("Overlay HTTP requires authenticated OAuth admission");
                server.overlay = new OverlayBridge(config, backend, server::resetPending);
                if (server.overlay.hasGateway()) backend.configureEndpointGraph(server.overlay::open);
            }
            if (!backend.configure(config)) {
                throw new IllegalStateException("Backend configuration failed; see stderr for details");
            }
            if (transport.equals("http")) {
                server.startHttp(config);
            } else {
                server.startStdio(config);
            }
            return server;
        } catch (Exception | Error error) {
            server.close();
            throw error;
        }
    }

    private McpSyncServer configure(
            McpServer.SyncSpecification<?> specification,
            Properties config,
            boolean rawSurface,
            HttpAuthorization surfaceAuthorization) {
        McpSchema.Tool tool =
                McpSchema.Tool.builder()
                        .name("execute_gremlin")
                        .description(
                                "Execute a Gremlin query against the configured backend. Queries"
                                    + " may mutate data.")
                        .inputSchema(
                                Map.of(
                                        "type",
                                        "object",
                                        "properties",
                                        Map.of(
                                                "query",
                                                Map.of(
                                                        "type",
                                                        "string",
                                                        "minLength",
                                                        1)),
                                        "required",
                                        List.of("query"),
                                        "additionalProperties",
                                        false))
                        .outputSchema(
                                Map.of(
                                        "type",
                                        "object",
                                        "properties",
                                        Map.of("results", Map.of("type", "array")),
                                        "required",
                                        List.of("results"),
                                        "additionalProperties",
                                        false))
                        .meta(
                                surfaceAuthorization == null
                                        ? Map.of()
                                        : surfaceAuthorization.toolMetadata())
                        .build();
        var spec =
                McpServerFeatures.SyncToolSpecification.builder()
                        .tool(tool)
                        .callHandler(
                                (exchange, request) -> {
                                    boolean root =
                                            surfaceAuthorization == null
                                                    ? localRoot(config)
                                                    : Boolean.TRUE.equals(
                                                            exchange.transportContext()
                                                                    .get("n2.root"));
                                    if (!rawSurface || !root)
                                        return failure("Root authority is required");
                                    var result = call(config, request.arguments());
                                    audit(principalNamespace,
                                            java.util.Objects.toString(
                                                    exchange.transportContext().get("n2.principal"),
                                                    "stdio"),
                                            "execute_gremlin",
                                            Boolean.TRUE.equals(result.isError())
                                                    ? "error"
                                                    : "succeeded",
                                            java.util.Objects.toString(
                                                    exchange.transportContext().get("n2.request"),
                                                    "stdio"));
                                    return result;
                                })
                        .build();
        McpSchema.Tool managementTool =
                McpSchema.Tool.builder()
                        .name("manage_graph")
                        .description(
                                "Inspect and manage the configured graph through structured native"
                                    + " operations. Requires administrative graph:manage and"
                                    + " graph:execute.")
                        .inputSchema(
                                Map.of(
                                        "type",
                                        "object",
                                        "properties",
                                        Map.of("request", ManagementRequest.schema()),
                                        "required",
                                        List.of("request"),
                                        "additionalProperties",
                                        false))
                        .meta(
                                surfaceAuthorization == null
                                        ? Map.of()
                                        : surfaceAuthorization.toolMetadata(true))
                        .build();
        var managementSpec =
                McpServerFeatures.SyncToolSpecification.builder()
                        .tool(managementTool)
                        .callHandler((exchange, request) -> manage(config, request.arguments(),
                                java.util.Objects.toString(exchange.transportContext().get("n2.principal"), "stdio")))
                        .build();
        var tools = new java.util.ArrayList<McpServerFeatures.SyncToolSpecification>();
        if (rawSurface) tools.add(spec);
        if (rawSurface && principalEquivalence != null) tools.add(principalManagementTool(surfaceAuthorization));
        if (rawSurface && surfaceAuthorization != null && surfaceAuthorization.oauth()
                && databaseReset != null) {
            tools.add(resetTool(DatabaseReset.INSPECT,
                    "Inspect this N2 installation's build and current database generation.", surfaceAuthorization));
            tools.add(resetTool(DatabaseReset.RESET,
                    "Erase the entire N2 prototype database and journals for this installation."
                            + " Requires the exact observed target and a stable operation_id.", surfaceAuthorization));
            tools.add(resetTool(DatabaseReset.STATUS,
                    "Read the private status of a database reset by operation_id.", surfaceAuthorization));
        }
        if (!rawSurface || surfaceAuthorization == null) tools.add(managementSpec);
        if (!rawSurface && surfaceAuthorization != null && surfaceAuthorization.oauth()) {
            tools.add(connectionMetadataTool(config, surfaceAuthorization));
            if (backend.supportsBulkTools()) {
                var attribution = McpSchema.Tool.builder().name(WriteProvenance.TOOL)
                        .description("Read the namespace-qualified writer hash for selected source elements.")
                        .inputSchema(Map.of("type", "object", "properties", Map.of("request", WriteProvenance.schema()),
                                "required", List.of("request"), "additionalProperties", false))
                        .annotations(McpSchema.ToolAnnotations.builder().readOnlyHint(true).build())
                        .meta(surfaceAuthorization.toolMetadata()).build();
                tools.add(McpServerFeatures.SyncToolSpecification.builder().tool(attribution)
                        .callHandler((exchange, request) -> dataOperation(config, WriteProvenance.TOOL,
                                request.arguments(), (String) exchange.transportContext().get("n2.principal"), null))
                        .build());
            }
        }
        if (backend.supportsBulkTools() && surfaceAuthorization != null
                && surfaceAuthorization.semanticMaintenanceEnabled()) {
            for (String name : SemanticMaintenance.TOOLS) {
                tools.add(McpServerFeatures.SyncToolSpecification.builder()
                        .tool(maintenanceTool(name, surfaceAuthorization))
                        .callHandler((exchange, request) -> {
                            String principal = java.util.Objects.toString(
                                    exchange.transportContext().get("n2.principal"), "");
                            String namespace = surfaceAuthorization.maintenanceNamespace(principal);
                            if (namespace == null) return failure("Semantic maintenance authority is required");
                            var arguments = request.arguments();
                            if (arguments == null || arguments.size() != 1
                                    || !(arguments.get("request") instanceof Map<?, ?>))
                                return failure("Exactly one request object is required");
                            var scoped = us.solkirkman.jezero.bulk.Bulk.obj(arguments.get("request"));
                            if (scoped.containsKey("namespace") && !namespace.equals(scoped.get("namespace")))
                                return failure("Namespace is outside the semantic maintenance grant");
                            var result = dataOperation(config, name, arguments, principal, namespace);
                            audit(principalNamespace, principal, name, Boolean.TRUE.equals(result.isError()) ? "error" : "succeeded",
                                    java.util.Objects.toString(exchange.transportContext().get("n2.request"), ""));
                            return result;
                        }).build());
            }
        }
        var bulkTools = backend.supportsBulkTools()
                ? List.of(us.solkirkman.jezero.bulk.Bulk.INGEST, "insert_source_trees", "bind_source_concepts", "get_source_concept_paths",
                        us.solkirkman.jezero.bulk.Bulk.SOURCE_RESULTS, SourceMetadata.READ,
                        us.solkirkman.jezero.bulk.Bulk.LOOKUP_TERMS, us.solkirkman.jezero.bulk.Bulk.ASSERT_SYNONYM)
                : List.<String>of();
        for (String name : bulkTools) {
            var requestSchema = new java.util.LinkedHashMap<>(us.solkirkman.jezero.bulk.Bulk.schema(name));
            var inputSchema = new java.util.LinkedHashMap<String, Object>(Map.of(
                    "type", "object", "properties", Map.of("request", requestSchema),
                    "required", List.of("request"), "additionalProperties", false));
            var definitions = requestSchema.remove("$defs");
            if (definitions != null) inputSchema.put("$defs", definitions);
            var descriptorBuilder =
                    McpSchema.Tool.builder()
                            .name(name)
                            .description(SourceMetadata.READ.equals(name)
                                    ? "Read provenance occurrences for an exact published source root in the selected namespace."
                                    : us.solkirkman.jezero.bulk.Bulk.SOURCE_RESULTS.equals(name)
                                    ? "Match a search_tree anchored in qualified concepts. Returns exact source text"
                                            + " with its stored source locator, original author and original timestamp,"
                                            + " and the matched graph node IDs that justify each source."
                                            + " Tree search includes explicit antonym contrast by default."
                                            + " Set thesaurus=true for offline English lexical alternatives."
                                            + " Compares phrase parents and records supported concept links by default."
                                            + " Set compare_result_parents=false to skip this."
                                            + " Supports source_filter and opaque cursors."
                                    : us.solkirkman.jezero.bulk.Bulk.LOOKUP_TERMS.equals(name)
                                    ? "Discover candidate concepts for text and language, with direct vocabulary"
                                            + " and one-hop explicit synonym evidence. Supports signed cursors."
                                    : us.solkirkman.jezero.bulk.Bulk.ASSERT_SYNONYM.equals(name)
                                    ? "Assert a symmetric synonym between visible concepts with published source evidence."
                                    : us.solkirkman.jezero.bulk.Bulk.INGEST.equals(name)
                                    ? "Durably queue nested source trees and inline concept choices. Each root"
                                            + " publishes only after its construction and bindings verify. Use one"
                                            + " batch_id for submission, status, and resume."
                                    : java.util.Set.of("insert_source_trees", "bind_source_concepts").contains(name)
                                    ? "Write caller-prepared source or binding intent. Batch mode uses batch_id"
                                            + " and returns independent per-root outcomes with signed result cursors."
                                            + " Set async=true on a batch for durable early acceptance."
                                    : "Mechanical N2 graph operation using caller-selected graph seeds."
                                            + " Supports signed result cursors.")
                            .inputSchema(inputSchema)
                            .meta(
                                    surfaceAuthorization == null
                                            ? Map.of()
                                            : surfaceAuthorization.toolMetadata());
            if (us.solkirkman.jezero.bulk.Bulk.SOURCE_RESULTS.equals(name))
                descriptorBuilder.outputSchema(us.solkirkman.jezero.bulk.Bulk.sourceResultsSchema());
            var descriptor = descriptorBuilder.build();
            if (!rawSurface || surfaceAuthorization == null)
                tools.add(
                        McpServerFeatures.SyncToolSpecification.builder()
                                .tool(descriptor)
                                .callHandler(
                                        (exchange, request) ->
                                                dataOperation(
                                                        config,
                                                        name,
                                                        request.arguments(),
                                                        java.util.Objects.toString(
                                                                exchange.transportContext()
                                                                        .get("n2.principal"),
                                                                "stdio"),
                                                        null))
                                .build());
        }
        return specification
                .jsonMapper(Json.MAPPER)
                .serverInfo(
                        Configuration.text(config, "mcp.name", "Jezero"),
                        Configuration.text(config, "mcp.version", "0.1.0"))
                .capabilities(McpSchema.ServerCapabilities.builder().tools(false).build())
                .tools(tools)
                .build();
    }

    private McpSchema.CallToolResult call(
            Properties config, Map<String, Object> arguments) {
        if (resetPending()) return resetInProgress();
        if (arguments == null
                || arguments.size() != 1
                || !(arguments.get("query") instanceof String query)
                || query.isBlank()) {
            return failure("A nonempty query string is required");
        }
        try {
            List<Object> results = backend.executeGremlin(query);
            Map<String, Object> data = Map.of("results", results);
            int budget = responseBudget(config);
            var result = packResponse(data, false, budget);
            if (Json.bytes(result) > budget) {
                return failure(
                        "Query completed but its result exceeds mcp.max-response-bytes; "
                                + "a write may have committed. Do not automatically retry writes.");
            }
            return result;
        } catch (RuntimeException error) {
            return failure(
                    error.getMessage() == null ? "Gremlin query failed" : error.getMessage());
        }
    }

    private static int responseBudget(Properties config) {
        return Configuration.integer(config, "mcp.max-response-bytes", 1048576, 4096, Integer.MAX_VALUE) - 1024;
    }

    static McpSchema.CallToolResult packResponse(Map<String, Object> data, boolean error, int budget) {
        var response = McpSchema.CallToolResult.builder().structuredContent(data)
                .addTextContent(Json.string(data)).isError(error).build();
        if (Json.bytes(response) <= budget) return response;
        // Preserve the complete result when the legacy text copy would exceed
        // the encoded MCP envelope.
        return McpSchema.CallToolResult.builder().structuredContent(data)
                .addTextContent("The complete reply is in structuredContent.").isError(error).build();
    }

    private McpSchema.CallToolResult manage(Properties config, Map<String, Object> args, String principal) {
        if (resetPending()) return resetInProgress();
        if (authorization == null && !Configuration.flag(config, "management.enabled", false))
            return failure("Local management privilege is not enabled");
        try {
            if (args == null || args.size() != 1 || !args.containsKey("request"))
                return failure("Exactly one structured request is required");
            var data =
                    backend.manageGraph(ManagementRequest.object(args.get("request")), principal);
            int budget = responseBudget(config);
            var result = packResponse(data, !List.of("succeeded", "accepted", "running")
                    .contains(data.get("status")), budget);
            if (Json.bytes(result) > budget)
                return failure(
                        "Management result exceeds response budget. Inspect the same operation_id;"
                            + " do not resubmit the mutation.");
            return result;
        } catch (us.solkirkman.jezero.config.NamespaceProfiles.Rejected e) {
            return scopeFailure(e);
        } catch (RuntimeException e) {
            return failure(e.getMessage() == null ? "Management failed" : e.getMessage());
        }
    }

    private McpSchema.CallToolResult dataOperation(
            Properties config, String name, Map<String, Object> arguments,
            String principal, String maintenanceNamespace) {
        if (resetPending()) return resetInProgress();
        try {
            if (arguments == null || arguments.size() != 1 || !arguments.containsKey("request"))
                throw new IllegalArgumentException("Exactly one request object is required");
            var request = us.solkirkman.jezero.bulk.Bulk.obj(arguments.get("request"));
            var result = maintenanceNamespace == null
                    ? backend.dataOperation(name, request, principal)
                    : backend.semanticMaintenanceOperation(name, request, principal, maintenanceNamespace);
            int budget = responseBudget(config);
            var response = packResponse(result, Set.of("error", "outcome_unknown", "conflict", "rolled_back")
                    .contains(result.get("status")), budget);
            if (Json.bytes(response) > budget) {
                var bounded =
                        us.solkirkman.jezero.bulk.Bulk.m(
                                "status",
                                "error",
                                "code",
                                "RESULT_TOO_LARGE",
                                "effects",
                                result.getOrDefault("effects", "unknown"),
                                "message",
                                "Result exceeds the MCP response budget. Inspect or resume"
                                    + " a write with the same operation ID.");
                return McpSchema.CallToolResult.builder()
                        .structuredContent(bounded)
                        .addTextContent(Json.string(bounded))
                        .isError(true)
                        .build();
            }
            return response;
        } catch (us.solkirkman.jezero.config.NamespaceProfiles.Rejected e) {
            return scopeFailure(e);
        } catch (UnsupportedOperationException e) {
            var result =
                    us.solkirkman.jezero.bulk.Bulk.m(
                            "status",
                            "error",
                            "code",
                            "CAPABILITY_UNAVAILABLE",
                            "effects",
                            "none",
                            "message",
                            e.getMessage());
            return McpSchema.CallToolResult.builder()
                    .structuredContent(result)
                    .addTextContent(Json.string(result))
                    .isError(true)
                    .build();
        } catch (RuntimeException e) {
            var result =
                    us.solkirkman.jezero.bulk.Bulk.m(
                            "status",
                            "error",
                            "code",
                            "REQUEST_FAILED",
                            "effects",
                            "unknown",
                            "message",
                            e.getMessage() == null
                                    ? "Inspect the same operation_id"
                                    : e.getMessage());
            return McpSchema.CallToolResult.builder()
                    .structuredContent(result)
                    .addTextContent(Json.string(result))
                    .isError(true)
                    .build();
        }
    }

    private boolean resetPending() {
        return databaseReset != null && databaseReset.pending();
    }

    private static McpSchema.CallToolResult resetInProgress() {
        var result = Map.of("status", "error", "code", "RESET_IN_PROGRESS", "effects", "none");
        return McpSchema.CallToolResult.builder()
                .structuredContent(result).addTextContent(Json.string(result)).isError(true).build();
    }

    private static McpSchema.Tool maintenanceTool(String name, HttpAuthorization auth) {
        return McpSchema.Tool.builder().name(name).description(SemanticMaintenance.description(name))
                .inputSchema(Map.of("type", "object", "properties",
                        Map.of("request", SemanticMaintenance.schema(name)),
                        "required", List.of("request"), "additionalProperties", false))
                .meta(auth.toolMetadata()).build();
    }

    private McpServerFeatures.SyncToolSpecification connectionMetadataTool(Properties config, HttpAuthorization auth) {
        int maxResponse = Configuration.integer(config, "mcp.max-response-bytes", 1048576, 4096, Integer.MAX_VALUE);
        var profiles = NamespaceProfiles.from(config);
        var subject = Map.of("type", "string", "minLength", 1);
        var tool = McpSchema.Tool.builder()
                .name("get_connection_metadata")
                .description("Return namespace-qualified hashes for this OAuth principal and its equivalent principals.")
                .inputSchema(Map.of("type", "object", "properties", Map.of("namespace", subject), "additionalProperties", false))
                .outputSchema(Map.of(
                        "type", "object",
                        "properties", Map.of("namespace", subject, "principal", subject, "equivalent_principals",
                                Map.of("type", "array", "items", subject, "minItems", 1, "uniqueItems", true)),
                        "required", List.of("namespace", "principal", "equivalent_principals")))
                .annotations(McpSchema.ToolAnnotations.builder().readOnlyHint(true).build())
                .meta(auth.toolMetadata())
                .build();
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(tool)
                .callHandler((exchange, request) -> {
                    String principal = (String) exchange.transportContext().get("n2.principal");
                    try {
                        String namespace = profiles.select(request.arguments() == null ? Map.of() : request.arguments(),
                                principal, false).prefix();
                        var equivalent = principalEquivalence.equivalents(principal).stream()
                                .map(subjectId -> TypedIds.securityPrincipal(namespace, subjectId)).sorted().toList();
                        var metadata = Map.<String, Object>of("namespace", namespace,
                                "principal", TypedIds.securityPrincipal(namespace, principal),
                                "equivalent_principals", equivalent);
                        var result = McpSchema.CallToolResult.builder()
                                .structuredContent(metadata).addTextContent(Json.string(metadata)).isError(false).build();
                        return Json.bytes(result) > maxResponse - 1024
                                ? failure("Equivalent principals exceed the configured response budget") : result;
                    } catch (NamespaceProfiles.Rejected e) {
                        return scopeFailure(e);
                    } catch (IllegalStateException e) {
                        return failure(e.getMessage());
                    }
                }).build();
    }

    private McpServerFeatures.SyncToolSpecification principalManagementTool(HttpAuthorization auth) {
        var tool = McpSchema.Tool.builder().name(PrincipalEquivalence.TOOL)
                .description("Link or unlink two principal hashes or exact OAuth subjects. Requires management root authority.")
                .inputSchema(PrincipalEquivalence.schema()).meta(auth.toolMetadata()).build();
        return McpServerFeatures.SyncToolSpecification.builder().tool(tool)
                .callHandler((exchange, request) -> {
                    var context = exchange.transportContext();
                    if (!Boolean.TRUE.equals(context.get("n2.root"))) return failure("Root authority is required");
                    String principal = (String) context.get("n2.principal");
                    McpSchema.CallToolResult response;
                    try {
                        var result = principalEquivalence.change(principal, request.arguments(), principalNamespace,
                                auth.admittedSubjects());
                        response = McpSchema.CallToolResult.builder().structuredContent(result)
                                .addTextContent(Json.string(result)).isError(false).build();
                    } catch (IllegalArgumentException | IllegalStateException e) {
                        response = failure(e.getMessage());
                    }
                    audit(principalNamespace, principal, PrincipalEquivalence.TOOL,
                            Boolean.TRUE.equals(response.isError()) ? "error" : "succeeded",
                            java.util.Objects.toString(context.get("n2.request"), "unresolved"));
                    return response;
                }).build();
    }

    private McpServerFeatures.SyncToolSpecification resetTool(
            String name, String description, HttpAuthorization auth) {
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder().name(name).description(description)
                        .inputSchema(DatabaseReset.schema(name)).meta(auth.toolMetadata()).build())
                .callHandler((exchange, request) -> {
                    var context = exchange.transportContext();
                    if (!Boolean.TRUE.equals(context.get("n2.root"))) {
                        return failure("Root authority is required");
                    }
                    var result = databaseReset.call(name, request.arguments());
                    boolean error = Set.of("error", "failed").contains(result.get("status"));
                    audit(principalNamespace, java.util.Objects.toString(context.get("n2.principal"), "unresolved"),
                            name, error ? "error" : "succeeded",
                            java.util.Objects.toString(context.get("n2.request"), "unresolved"));
                    return McpSchema.CallToolResult.builder()
                            .structuredContent(result).addTextContent(Json.string(result)).isError(error).build();
                }).build();
    }

    private static McpSchema.CallToolResult scopeFailure(us.solkirkman.jezero.bulk.Bulk.Failure e) {
        var result = us.solkirkman.jezero.bulk.Bulk.m(
                "status", "error", "code", e.code, "effects", "none", "message", e.getMessage());
        return McpSchema.CallToolResult.builder()
                .structuredContent(result).addTextContent(Json.string(result)).isError(true).build();
    }

    private static McpSchema.CallToolResult failure(String message) {
        String bounded = message.length() > 2048 ? message.substring(0, 2048) : message;
        return McpSchema.CallToolResult.builder().addTextContent(bounded).isError(true).build();
    }

    private McpSyncServer configureOverlay(McpServer.SyncSpecification<?> builder, HttpAuthorization auth) {
        var descriptor = McpSchema.Tool.builder().name(OverlayBridge.TOOL)
                .description("Inspect or change this installation’s overlay configuration.")
                .inputSchema(Map.of("type", "object", "properties", Map.of("request",
                        OverlayBridge.schema()), "required", List.of("request"), "additionalProperties", false))
                .meta(auth.toolMetadata()).build();
        var tool = McpServerFeatures.SyncToolSpecification.builder().tool(descriptor)
                .callHandler((exchange, call) -> {
                    if (resetPending()) return resetInProgress();
                    try {
                        var request = us.solkirkman.jezero.bulk.Bulk.obj(call.arguments().get("request"));
                        var result = overlay.relay((String) exchange.transportContext().get("n2.principal"),
                                (String) exchange.transportContext().get("n2.session"), request);
                        return McpSchema.CallToolResult.builder().structuredContent(result)
                                .addTextContent(Json.string(result))
                                .isError("error".equals(result.get("status"))).build();
                    } catch (IllegalArgumentException e) {
                        return failure("Invalid overlay request");
                    }
                }).build();
        return builder.jsonMapper(Json.MAPPER).serverInfo("Jezero N2 Overlay", "0.1.0")
                .capabilities(McpSchema.ServerCapabilities.builder().tools(false).build())
                .tools(List.of(tool)).requestTimeout(Duration.ofSeconds(30)).build();
    }

    private void startHttp(Properties config) throws Exception {
        String host = Configuration.text(config, "mcp.host", "127.0.0.1");
        String endpoint = Configuration.text(config, "mcp.path", "/mcp");
        if (!endpoint.startsWith("/")
                || endpoint.contains("*")
                || endpoint.contains("?")
                || endpoint.contains("#")) {
            throw new IllegalArgumentException("mcp.path must be an absolute servlet path");
        }
        String managementEndpoint =
                Configuration.text(
                        config,
                        "mcp.management-path",
                        endpoint.endsWith("/mcp")
                                ? endpoint.substring(0, endpoint.length() - 4) + "/management/mcp"
                                : endpoint + "/management/mcp");
        if (!managementEndpoint.startsWith("/")
                || managementEndpoint.contains("*")
                || managementEndpoint.contains("?")
                || managementEndpoint.contains("#")
                || managementEndpoint.equals(endpoint))
            throw new IllegalArgumentException(
                    "mcp.management-path must be a distinct absolute servlet path");
        var managementAuthorization = authorization.managementSurface(config, managementEndpoint);
        http = new Server();
        connector = new ServerConnector(http);
        connector.setHost(host);
        connector.setPort(Configuration.integer(config, "mcp.port", 8080, 0, 65535));
        http.addConnector(connector);
        var context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        context.setContextPath("/");
        mcp = registerSurface(context, config, host, endpoint, authorization, false, false);
        managementMcp =
                registerSurface(
                        context, config, host, managementEndpoint, managementAuthorization, true, false);
        if (overlay != null && overlay.hasGateway()) {
            String overlayPath = Configuration.required(config, "overlay.mcp-path");
            if (!overlayPath.matches("/[A-Za-z0-9/_-]+")
                    || overlayPath.equals(endpoint) || overlayPath.equals(managementEndpoint))
                throw new IllegalArgumentException("Overlay requires a distinct MCP path");
            var overlayAuth = authorization.overlaySurface(config, overlayPath, overlay.gatewaySubjects(), managementAuthorization);
            overlayMcp = registerSurface(context, config, host, overlayPath, overlayAuth, false, true);
        }
        http.setHandler(context);
        http.start();
    }

    private McpSyncServer registerSurface(
            ServletContextHandler context,
            Properties config,
            String host,
            String endpoint,
            HttpAuthorization auth,
            boolean rawSurface, boolean overlaySurface) {
        var transport =
                HttpServletStreamableServerTransportProvider.builder()
                        .jsonMapper(Json.MAPPER)
                        .mcpEndpoint(endpoint)
                        .contextExtractor(
                                request ->
                                        io.modelcontextprotocol.common.McpTransportContext.create(
                                                Map.of(
                                                        "n2.principal",
                                                        java.util.Objects.toString(
                                                                request.getAttribute(
                                                                        "n2.principal"),
                                                                "unresolved"),
                                                        "n2.session",
                                                        java.util.Objects.toString(request.getAttribute("n2.session"), ""),
                                                        "n2.root",
                                                        Boolean.TRUE.equals(
                                                                request.getAttribute("n2.root")),
                                                        "n2.request",
                                                        java.util.Objects.toString(
                                                                request.getAttribute("n2.request"),
                                                                "unresolved"))))
                        .keepAliveInterval(null)
                        .maxRequestSize(
                                Configuration.integer(
                                        config,
                                        "mcp.max-request-bytes",
                                        1048576,
                                        1024,
                                        Integer.MAX_VALUE))
                        .build();
        var server = overlaySurface ? configureOverlay(McpServer.sync(transport), auth)
                : configure(McpServer.sync(transport), config, rawSurface, auth);
        var holder = new ServletHolder(transport);
        holder.setAsyncSupported(true);
        context.addServlet(holder, endpoint);
        var filter = new FilterHolder(new RequestFilter(config, host, auth, rawSurface,
                backend.supportsBulkTools(), overlaySurface ? overlay : null));
        filter.setAsyncSupported(true);
        context.addFilter(
                filter, endpoint, EnumSet.of(DispatcherType.REQUEST, DispatcherType.ASYNC));
        if (auth.oauth())
            context.addServlet(
                    new ServletHolder(
                            new HttpServlet() {
                                @Override
                                protected void doGet(
                                        HttpServletRequest req, HttpServletResponse res)
                                        throws IOException {
                                    res.setContentType("application/json");
                                    res.setCharacterEncoding("UTF-8");
                                    res.setHeader("Access-Control-Allow-Origin", "*");
                                    res.getWriter().write(Json.string(auth.metadata()));
                                }
                            }),
                    auth.metadataPath());
        return server;
    }

    private static boolean localRoot(Properties config) {
        return Arrays.stream(Configuration.text(config, "root.principals", "").split(","))
                .map(String::strip)
                .anyMatch("stdio"::equals);
    }

    private static void audit(String namespace, String principal, String tool, String outcome, String request) {
        if (namespace != null && !"unverified".equals(principal) && !"unresolved".equals(principal)) {
            principal = TypedIds.securityPrincipal(namespace, principal);
        }
        System.err.println(
                Json.string(
                        Map.of(
                                "event",
                                "n2_management_call",
                                "principal",
                                principal,
                                "tool",
                                tool,
                                "outcome",
                                outcome,
                                "request_id",
                                request)));
    }

    private void startStdio(Properties config) {
        InputStream input =
                new FilterInputStream(System.in) {
                    @Override
                    public int read() throws IOException {
                        int count = super.read();
                        if (count == -1) stopped.countDown();
                        return count;
                    }

                    @Override
                    public int read(byte[] bytes, int offset, int length) throws IOException {
                        int count = super.read(bytes, offset, length);
                        if (count == -1) stopped.countDown();
                        return count;
                    }
                };
        var transport =
                new StdioServerTransportProvider(
                        Json.MAPPER,
                        input,
                        protocolOutput,
                        Configuration.integer(
                                config, "mcp.max-request-bytes", 1048576, 1024, Integer.MAX_VALUE));
        mcp = configure(McpServer.sync(transport), config, localRoot(config), null);
    }

    public int port() {
        if (connector == null) throw new IllegalStateException("HTTP transport is not active");
        return connector.getLocalPort();
    }

    public void await() throws InterruptedException {
        stopped.await();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            if (overlayMcp != null) overlayMcp.close();
            if (managementMcp != null) managementMcp.close();
            if (mcp != null) mcp.close();
        } finally {
            try {
                if (http != null) http.stop();
            } catch (Exception error) {
                System.err.println(
                        "Unable to stop HTTP transport: " + error.getClass().getSimpleName());
            } finally {
                try {
                    if (overlay != null) overlay.close();
                    backend.close();
                } finally {
                    stopped.countDown();
                }
            }
        }
    }

    private static final class RequestFilter implements Filter {
        private final HttpAuthorization authorization;
        private final String principalNamespace;
        private final Set<String> hosts;
        private final Set<String> origins;
        private final int maxRequest;
        private final boolean rawSurface;
        private final List<McpSchema.Tool> maintenanceCatalog;
        private final OverlayBridge overlay;
        private final java.util.concurrent.ConcurrentMap<String, String> sessions =
                new java.util.concurrent.ConcurrentHashMap<>();

        RequestFilter(
                Properties config,
                String host,
                HttpAuthorization authorization,
                boolean rawSurface, boolean supportsBulk, OverlayBridge overlay) {
            this.overlay = overlay;
            this.rawSurface = rawSurface;
            this.authorization = authorization;
            principalNamespace = authorization.oauth() ? Configuration.required(config, "namespace.primary-prefix") : null;
            maintenanceCatalog = supportsBulk && authorization.semanticMaintenanceEnabled()
                    ? SemanticMaintenance.TOOLS.stream().map(n -> maintenanceTool(n, authorization)).toList()
                    : List.of();
            maxRequest =
                    Configuration.integer(
                            config, "mcp.max-request-bytes", 1048576, 1024, Integer.MAX_VALUE);
            hosts = csv(Configuration.text(config, "mcp.allowed-hosts", host));
            origins = csv(Configuration.text(config, "mcp.allowed-origins", ""));
            if (hosts.isEmpty() || hosts.contains("0.0.0.0") || hosts.contains("::")) {
                throw new IllegalArgumentException(
                        "mcp.allowed-hosts must list the client-visible hostnames");
            }
        }

        @Override
        public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
                throws IOException, jakarta.servlet.ServletException {
            var req = (HttpServletRequest) request;
            var res = (HttpServletResponse) response;
            String credential = req.getHeader("Authorization");
            HttpAuthorization.Failure failure =
                    rawSurface
                            ? authorization.authenticateManagementSurface(credential)
                            : authorization.authenticate(credential);
            if (failure != null) {
                if (rawSurface)
                    audit(principalNamespace,
                            failure == HttpAuthorization.Failure.INSUFFICIENT_SCOPE
                                    ? authorization.principal(credential)
                                    : "unverified",
                            "management_admission",
                            "denied",
                            java.util.UUID.randomUUID().toString());
                reject(req, res, failure, credential == null, false);
                return;
            }
            String principal = authorization.principal(credential);
            String correlation = java.util.UUID.randomUUID().toString();
            req.setAttribute("n2.principal", principal);
            boolean root = rawSurface && authorization.isRoot(principal);
            req.setAttribute("n2.root", root);
            req.setAttribute("n2.request", correlation);
            String session = req.getHeader("Mcp-Session-Id");
            req.setAttribute("n2.session", session);
            String requestedHost = null;
            try {
                requestedHost = URI.create("http://" + req.getHeader("Host")).getHost();
            } catch (IllegalArgumentException ignored) {
            }
            String origin = req.getHeader("Origin");
            if (requestedHost == null
                    || !hosts.contains(requestedHost.toLowerCase(Locale.ROOT))
                    || (origin != null && !origins.contains(origin.toLowerCase(Locale.ROOT)))) {
                res.sendError(403, "Host or Origin is not allowed");
                return;
            }
            if (session != null) {
                String boundPrincipal = sessions.get(session);
                if (boundPrincipal == null) {
                    res.setHeader("Cache-Control", "no-store");
                    res.setStatus(HttpServletResponse.SC_NOT_FOUND);
                    return;
                }
                if (!principal.equals(boundPrincipal)) {
                    res.sendError(403, "Session does not belong to this principal");
                    return;
                }
            }
            if ("GET".equals(req.getMethod())) {
                // Optional SSE listening streams can pin a shared reverse proxy connection
                // indefinitely. Tool results still use the SDK's finite POST response streams.
                res.setHeader("Allow", "POST, DELETE");
                res.setStatus(HttpServletResponse.SC_METHOD_NOT_ALLOWED);
                return;
            }
            if ("POST".equals(req.getMethod())) {
                byte[] body = req.getInputStream().readNBytes(maxRequest + 1);
                if (body.length > maxRequest) {
                    res.sendError(413, "Request too large");
                    return;
                }
                var buffered = new BufferedRequest(req, body);
                Object rpc;
                try {
                    rpc = Json.parse(new String(body, StandardCharsets.UTF_8));
                } catch (IllegalArgumentException e) {
                    res.sendError(400, "Invalid JSON request");
                    return;
                }
                if (!(rpc instanceof Map<?, ?> message)) {
                    res.sendError(400, "A single JSON-RPC request is required");
                    return;
                }
                boolean management =
                        "tools/call".equals(message.get("method"))
                                && message.get("params") instanceof Map<?, ?> p
                                && "manage_graph".equals(p.get("name"));
                Object tool = "tools/call".equals(message.get("method"))
                                && message.get("params") instanceof Map<?, ?> p ? p.get("name") : null;
                boolean rawCall = "execute_gremlin".equals(tool) || DatabaseReset.isResetTool(tool)
                        || PrincipalEquivalence.TOOL.equals(tool);
                if ((rawCall && !root) || (SemanticMaintenance.isTool(tool) && maintenanceCatalog.isEmpty())
                        || (overlay != null && tool != null && !OverlayBridge.TOOL.equals(tool))) {
                    audit(principalNamespace, principal, tool.toString(), "unavailable_on_surface", correlation);
                    var error = new java.util.LinkedHashMap<String, Object>();
                    error.put("jsonrpc", "2.0");
                    error.put("id", message.get("id"));
                    error.put(
                            "error",
                            Map.of("code", -32601, "message", "Tool unavailable on this surface"));
                    res.setContentType("application/json");
                    res.getWriter().write(Json.string(error));
                    return;
                }
                if (rawSurface && !root && "tools/list".equals(message.get("method"))) {
                    if (session == null) {
                        res.sendError(403, "Initialize a management session first");
                        return;
                    }
                    var reply = new java.util.LinkedHashMap<String, Object>();
                    reply.put("jsonrpc", "2.0");
                    reply.put("id", message.get("id"));
                    reply.put("result", Map.of("tools", maintenanceCatalog));
                    res.setContentType("application/json");
                    res.getWriter().write(Json.string(reply));
                    return;
                }
                if (management) {
                    failure = authorization.authenticate(credential, true);
                    if (failure != null) {
                        reject(buffered, res, failure, false, true);
                        return;
                    }
                }
                var boundResponse =
                        new HttpServletResponseWrapper(res) {
                            @Override
                            public void setHeader(String name, String value) {
                                if ("Mcp-Session-Id".equalsIgnoreCase(name))
                                    sessions.put(value, principal);
                                super.setHeader(name, value);
                            }

                            @Override
                            public void addHeader(String name, String value) {
                                if ("Mcp-Session-Id".equalsIgnoreCase(name))
                                    sessions.put(value, principal);
                                super.addHeader(name, value);
                            }
                        };
                chain.doFilter(buffered, boundResponse);
            } else {
                chain.doFilter(request, response);
                if ("DELETE".equals(req.getMethod()) && session != null && res.getStatus() < 300) {
                    sessions.remove(session, principal);
                }
            }
        }

        private void reject(
                HttpServletRequest req,
                HttpServletResponse res,
                HttpAuthorization.Failure failure,
                boolean missing,
                boolean management)
                throws IOException {
            boolean unavailable = failure == HttpAuthorization.Failure.KEYS_UNAVAILABLE;
            String challenge =
                    unavailable ? null : authorization.challenge(failure, missing, management);
            res.setStatus(
                    unavailable
                            ? 503
                            : failure == HttpAuthorization.Failure.INSUFFICIENT_SCOPE ? 403 : 401);
            res.setContentType("application/json");
            res.setCharacterEncoding("UTF-8");
            res.setHeader("Cache-Control", "no-store");
            if (unavailable) res.setHeader("Retry-After", "30");
            else res.setHeader("WWW-Authenticate", challenge);
            Object id = null;
            if ("POST".equals(req.getMethod())) {
                try {
                    byte[] body = req.getInputStream().readNBytes(65537);
                    if (body.length <= 65536
                            && Json.parse(new String(body, StandardCharsets.UTF_8))
                                    instanceof Map<?, ?> rpc) {
                        Object candidate = rpc.get("id");
                        if (candidate instanceof String || candidate instanceof Number)
                            id = candidate;
                    }
                } catch (IllegalArgumentException ignored) {
                }
            }
            var error =
                    McpSchema.CallToolResult.builder()
                            .isError(true)
                            .addTextContent(
                                    unavailable
                                            ? "Authentication keys temporarily unavailable"
                                            : "Authentication required");
            if (!unavailable && authorization.oauth()) {
                error.meta(
                        Map.of(
                                "mcp/www_authenticate",
                                List.of(authorization.challenge(failure, false, management))));
            }
            var rpc = new java.util.LinkedHashMap<String, Object>();
            rpc.put("jsonrpc", "2.0");
            rpc.put("id", id);
            rpc.put("result", error.build());
            res.getWriter().write(Json.string(rpc));
        }

        private static final class BufferedRequest extends HttpServletRequestWrapper {
            private final byte[] body;

            BufferedRequest(HttpServletRequest req, byte[] body) {
                super(req);
                this.body = body;
            }

            @Override
            public ServletInputStream getInputStream() {
                var input = new ByteArrayInputStream(body);
                return new ServletInputStream() {
                    @Override
                    public int read() {
                        return input.read();
                    }

                    @Override
                    public int read(byte[] b, int o, int n) {
                        return input.read(b, o, n);
                    }

                    @Override
                    public boolean isFinished() {
                        return input.available() == 0;
                    }

                    @Override
                    public boolean isReady() {
                        return true;
                    }

                    @Override
                    public void setReadListener(ReadListener listener) {
                        throw new UnsupportedOperationException("Synchronous buffered input");
                    }
                };
            }

            @Override
            public java.io.BufferedReader getReader() {
                return new java.io.BufferedReader(
                        new java.io.InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
            }
        }

        private static Set<String> csv(String value) {
            return Arrays.stream(value.split(","))
                    .map(String::strip)
                    .filter(s -> !s.isEmpty())
                    .map(s -> s.toLowerCase(Locale.ROOT))
                    .collect(Collectors.toUnmodifiableSet());
        }
    }
}
