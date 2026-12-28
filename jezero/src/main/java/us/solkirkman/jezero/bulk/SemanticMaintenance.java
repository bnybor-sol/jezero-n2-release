/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.util.*;
import java.util.function.Function;

/** Explicit, source-supported maintenance. Semantic interpretation belongs to the caller. */
public final class SemanticMaintenance {
    public static final String LIST = "list_semantic_maintenance_work";
    public static final String INSPECT = "inspect_semantic_maintenance_source";
    public static final String REVIEW = "review_source_concepts";
    public static final List<String> TOOLS = List.of(LIST, INSPECT, REVIEW, SourceMetadata.LIST_ROOTS, SourceMetadata.BACKFILL);
    private static final int REVIEW_VERSION = 2;
    public static final List<String> TYPED_EDGE_ROLES = List.of("category", "composition", "ordering");

    private final BulkGraph graph;
    private final BulkJournal journal;
    private final int visits, responseBytes;
    private final Set<String> roles;
    private final String conceptContract;

    SemanticMaintenance(BulkGraph graph, BulkJournal journal, int visits,
                        int responseBytes, Set<String> roles,
                        String conceptContract) {
        this.graph = graph;
        this.journal = journal;
        this.visits = visits;
        this.responseBytes = responseBytes;
        this.roles = roles;
        this.conceptContract = conceptContract;
    }

    public static boolean isTool(Object name) {
        return name instanceof String tool && TOOLS.contains(tool);
    }

    public static boolean writes(String name) {
        return REVIEW.equals(name) || SourceMetadata.BACKFILL.equals(name);
    }

    public static String description(String name) {
        return switch (name) {
            case LIST -> "List published, fully bound sources awaiting review. Continuations page a read only.";
            case INSPECT -> "Inspect one source or a batch of source roots, bindings and typed assertions at observed review revisions.";
            case SourceMetadata.LIST_ROOTS -> "List published roots and content revisions in the owning namespace for source metadata backfill. Start with an empty request and follow cursor until null.";
            case SourceMetadata.BACKFILL -> "Attach provenance to a published, owned root under an exact content revision and occurrence key.";
            case REVIEW -> "Record evidence-backed reviews or abstentions, individually or in a batch with per-root outcomes.";
            default -> throw new IllegalArgumentException("Unknown semantic maintenance tool");
        };
    }

    public static Map<String, Object> schema(String name) {
        if (SourceMetadata.BACKFILL.equals(name)) return SourceMetadata.backfillSchema();
        if (SourceMetadata.LIST_ROOTS.equals(name)) return SourceMetadata.listSchema();
        var string = m("type", "string", "minLength", 1);
        var properties = m("namespace", string);
        var required = new ArrayList<String>();
        if (LIST.equals(name)) properties.put("cursor", string);
        if (INSPECT.equals(name)) {
            properties.putAll(m("source_id", string, "expected_review_revision", string, "cursor", string,
                    "batch", m("type", "array", "minItems", 1, "items", RootBatches.itemSchema(
                            m("source_id", string, "expected_review_revision", string),
                            "source_id", "expected_review_revision"))));
        }
        if (REVIEW.equals(name)) {
            var definition = m("type", "object", "properties", m(
                    "ref", string, "body", string, "language", m("type", "string"),
                    "node_type", m("enum", List.of("concept_leaf", "concept_branch"))),
                    "required", List.of("ref", "body"), "additionalProperties", false);
            var assertions = new ArrayList<Map<String, Object>>();
            for (var names : List.of(List.of("composition", "whole", "component", "role"),
                    List.of("category", "narrower", "broader"), List.of("ordering", "earlier", "later"))) {
                var fields = m("kind", m("const", names.getFirst()),
                        "evidence", m("type", "array", "minItems", 1, "items", string));
                names.stream().skip(1).forEach(key -> fields.put(key, string));
                assertions.add(m("type", "object", "properties", fields, "required",
                        new ArrayList<>(fields.keySet()), "additionalProperties", false));
            }
            assertions.add(
                    m(
                            "type",
                            "object",
                            "properties",
                            m(
                                    "kind",
                                    m("const", SourceAnnotations.KIND),
                                    "role",
                                    m("enum", List.of("subject", "genre", "provenance_concept")),
                                    "concept",
                                    string,
                                    "evidence",
                                    m("type", "array", "minItems", 1, "items", string),
                                    "external_refs",
                                    m("type", "array", "items", string)),
                            "required",
                            List.of("kind", "role", "concept", "evidence"),
                            "additionalProperties",
                            false));
            properties.putAll(m("operation_id", string, "source_id", string,
                    "expected_review_revision", string, "concepts", m("type", "array", "items", definition),
                    "assertions", m("type", "array", "items", m("oneOf", assertions)),
                    "outcome", m("enum", List.of("asserted", "reviewed_no_assertions")),
                    "status", m("const", true), "resume", m("const", true)));
            var item = new LinkedHashMap<String, Object>();
            for (String key : List.of("source_id", "expected_review_revision", "concepts", "assertions", "outcome"))
                item.put(key, properties.get(key));
            RootBatches.addWriteSchema(properties, RootBatches.itemSchema(item,
                    "source_id", "expected_review_revision", "outcome", "assertions"));
        }
        var schema = m("type", "object", "properties", properties, "required", required,
                "additionalProperties", false);
        if (REVIEW.equals(name)) {
            schema.put("anyOf", List.of(m("required", List.of("operation_id")),
                    m("required", List.of("batch_id")), m("required", List.of("cursor"))));
            properties.put("cursor", string);
        }
        return schema;
    }

    Map<String, Object> handle(String tool, Map<String, Object> request, String principal) {
        long end = Long.MAX_VALUE;
        if (REVIEW.equals(tool)) return review(request, principal, end);
        if (request.containsKey("cursor")) {
            fields(request, "cursor");
            var proof = journal.decode(text(request, "cursor"), principal, tool);
            String key = text(proof, "key");
            var state = journal.read(key);
            if (state == null) fail("INVALID_CURSOR", "Read selection expired");
            Function<BulkGraph.Reader, Map<String, Object>> page = r -> {
                String revision = readRevision(r);
                if (LIST.equals(tool) && !revision.equals(state.get("revision")))
                    fail("GRAPH_CHANGED", "Read changed. Restart from an initial request.");
                return LIST.equals(tool) ? feed(r, revision, text(state, "after"), principal, end)
                        : detail(r, state, key, ((Number) proof.get("offset")).intValue(), principal, end);
            };
            return LIST.equals(tool) ? graph.readSourceTopology(page) : graph.inspect(page);
        }
        if (LIST.equals(tool)) {
            fields(request);
            return graph.readSourceTopology(r -> feed(r, readRevision(r), "", principal, end));
        }
        fields(request, "source_id", "expected_review_revision");
        String id = sourceId(request, "source_id");
        return graph.inspect(r -> {
            var state = m("revision", readRevision(r), "source_id", id,
                    "expected_review_revision", text(request, "expected_review_revision"));
            return detail(r, state, "semantic-detail:" + uuid(), 0, principal, end);
        });
    }

    private static String readRevision(BulkGraph.Reader reader) {
        return hash(m("review_version", REVIEW_VERSION, "graph_revision", reader.revision()));
    }

    private Map<String, Object> feed(BulkGraph.Reader reader, String revision, String after,
                                     String principal, long end) {
        var records = new ArrayList<Map<String, Object>>();
        Map<String, Object> blocked = null;
        var ids = reader.rootIdsAfter(after, visits + 1);
        int processed = 0;
        while (processed < ids.size() && processed < visits) {
            String id = ids.get(processed);
            try {
                deadline(end);
                var source = tree(reader, id, end, false);
                if (source != null && reader.node(reviewId(id, source.revision())) == null) {
                    var next = m("source_id", id, "review_revision", source.revision());
                    if (!fits(records, next)) break;
                    records.add(next);
                }
            } catch (Failure limit) {
                if (!"WORK_LIMIT".equals(limit.code)) throw limit;
                if (processed == 0) {
                    if (deadlineReached(end)) throw limit;
                    blocked = m("source_id", id, "code", limit.code, "message", limit.getMessage());
                    after = id;
                    processed++;
                }
                // The unfinished root can be retried with a fresh reader unless it exhausted one by itself.
                break;
            }
            after = id;
            processed++;
        }
        String continuation = null;
        if (processed < ids.size()) {
            String key = "semantic-feed:" + uuid();
            journal.write(key, m("revision", revision, "after", after));
            continuation = cursor(key, LIST, principal, 0);
        }
        var result = m("contract", CONTRACT, "status", "complete", "records", records, "cursor", continuation);
        if (blocked != null) result.put("blocked_sources", List.of(blocked));
        return result;
    }

    record Tree(String id, String revision, List<Map<String, Object>> rows, Set<String> concepts) {}

    Tree tree(BulkGraph.Reader reader, String id, long end, boolean exactText) {
        if (!Namespaces.current().readable(id)) fail("NAMESPACE_DENIED", "Source is outside the current graph view");
        var foreign = reader.foreignReviewTree(id,exactText);
        if (foreign != null) {
            if (foreign.get("revision")==null) return null;
            var concepts = new LinkedHashSet<String>();
            for (var concept : list(foreign.get("concepts"))) concepts.add((String)concept);
            return new Tree(id,text(foreign,"revision"),objects(foreign.get("rows")),concepts);
        }
        var root = reader.node(id);
        if (root == null) return null;
        if (!"source_root".equals(type(root))) fail("WRONG_TYPE", "Expected a source root");
        var marker = reader.node(SourceIds.marker(id));
        if (marker == null || !"complete".equals(marker.get("lifecycle"))) return null;
        SourceLifecycle.published(reader, root, exactText);
        record Entry(String id, String parent, long position) {}
        var pending = new ArrayDeque<Entry>();
        pending.add(new Entry(id, "", 0));
        var seen = new HashSet<String>();
        var concepts = new LinkedHashSet<String>();
        var rows = new ArrayList<Map<String, Object>>();
        var bindings = new ArrayList<Map<String, Object>>();
        boolean fullyBound = true;
        while (!pending.isEmpty()) {
            deadline(end);
            var entry = pending.removeFirst();
            if (!seen.add(entry.id()))
                fail("INTEGRITY", "Cyclic or repeated source tree node");
            var node = require(reader, entry.id(), "source_root", "source_branch", "source_leaf");
            if (!id.equals(SourceLifecycle.root(reader, node)))
                fail("INTEGRITY", "Tree contains an unrelated source");
            var binding = Bindings.primary(reader, entry.id(), false, exactText);
            var edges = objects(binding.get("edges"));
            String bindingId = null;
            var languages = new TreeSet<String>();
            if (binding.get("marker") == null || edges.size() != 1
                    || binding.get("concept_id") == null) {
                fullyBound = false;
                if (!exactText) return null;
            } else {
                String bound = text(binding, "concept_id");
                var edge = edges.getFirst();
                bindingId = text(edge, "id");
                for (var assertion : Bindings.assertions(edge)) {
                    if (assertion.get("language") instanceof String language) languages.add(language);
                }
                concepts.add(bound);
                bindings.add(m("id", bindingId, "languages", new ArrayList<>(languages)));
            }
            if (exactText) {
                var row = m("record_type", "source", "id", entry.id(), "source_type", type(node),
                        "parent_id", entry.parent(), "source_index", entry.position(),
                        "concept_id", binding.get("concept_id"), "relation", binding.get("relation"),
                        "binding_id", bindingId, "binding_languages", new ArrayList<>(languages));
                addBody(rows, row, "text", (String) node.get("node_content"));
            }
            var children = new TreeMap<Long, String>();
            for (var edge : reader.edges(entry.id(), true)) {
                if (!"source_edge".equals(edge.get("label"))) continue;
                var link = require(reader, text(edge, "in"), "source_edge");
                var incoming = reader.edges(nodeId(link), true);
                if (incoming.size() != 1 || !"source_edge".equals(incoming.getFirst().get("label")))
                    fail("INTEGRITY", "Malformed source decomposition");
                long index = sourceIndex(link.get("source_index"));
                if (children.put(index, text(incoming.getFirst(), "in")) != null)
                    fail("INTEGRITY", "Duplicate source position");
            }
            long index = 0;
            for (var child : children.entrySet()) {
                if (child.getKey() != index++) fail("INTEGRITY", "Source positions are not contiguous");
                pending.addLast(new Entry(child.getValue(), entry.id(), child.getKey()));
            }
        }
        if (!fullyBound) return null;
        String revision = hash(m("version", REVIEW_VERSION, "manifest", marker.get("manifest_hash"),
                "publication", marker.get("owner"), "bindings", bindings));
        return new Tree(id, revision, rows, concepts);
    }

    private void addBody(List<Map<String, Object>> rows, Map<String, Object> metadata, String field, String value) {
        if (value == null || value.isEmpty()) {
            if (value != null) metadata.put(field, value);
            rows.add(metadata);
            return;
        }
        int chars = Math.max(1, (responseBytes - 1400) / 12);
        int count = value.codePointCount(0, value.length());
        int start = 0;
        for (int from = 0; from < count; from += chars) {
            int to = value.offsetByCodePoints(start, Math.min(chars, count - from));
            var part = new LinkedHashMap<>(metadata);
            part.putAll(m(field, value.substring(start, to), "text_offset", from, "text_complete", to == value.length()));
            rows.add(part);
            start = to;
        }
    }

    private Map<String, Object> detail(BulkGraph.Reader reader, Map<String, Object> state, String key, int offset,
                                       String principal, long end) {
        String id = text(state, "source_id");
        String expected = text(state, "expected_review_revision");
        var source =
                SourceAnnotations.contentReview(state)
                        ? publishedRootTree(reader, id, expected)
                        : requireTree(reader, id, expected, end, true);
        var rows =
                SourceAnnotations.contentReview(state)
                        ? contentRows(reader, id, end)
                        : detailRows(reader,source,end);
        var page = new ArrayList<Map<String, Object>>();
        int index = offset;
        while (index < rows.size() && fits(page, rows.get(index))) page.add(rows.get(index++));
        String continuation = null;
        if (index < rows.size()) {
            journal.write(key, state);
            continuation = cursor(key, INSPECT, principal, index);
        }
        var reviewed = reader.node(reviewId(id, source.revision()));
        return m("contract", CONTRACT, "status", "complete", "source_id", id, "review_revision", source.revision(),
                "review_status", reviewed == null ? "pending" : "reviewed", "records", page, "cursor", continuation);
    }

    private List<Map<String, Object>> contentRows(BulkGraph.Reader reader, String id, long end) {
        var rows = new ArrayList<Map<String, Object>>();
        addBody(
                rows,
                m("record_type", "source", "id", id, "source_type", "source_root"),
                "text",
                text(reader.node(id), "node_content"));
        rows.addAll(annotationRows(reader, id, end));
        return rows;
    }

    private List<Map<String, Object>> annotationRows(
            BulkGraph.Reader reader, String root, long end) {
        var rows = new ArrayList<Map<String, Object>>();
        String after = "";
        do {
            deadline(end);
            var page = reader.recallPage(root, true, after, 128);
            for (var edge : page.edges())
                if (SourceAnnotations.edge(edge)) {
                    var proof = SourceAnnotations.proof(reader, root, edge);
                    if (proof != null) {
                        proof.put("record_type", "source_annotation");
                        rows.add(proof);
                    }
                }
            after = page.after();
        } while (after != null);
        return rows;
    }

    List<Map<String,Object>> detailRows(BulkGraph.Reader reader, Tree source, long end) {
        var rows = new ArrayList<>(source.rows());
        rows.addAll(reader.reviewDetailWindow(window -> annotationRows(window, source.id(), end)));
        boolean remote = reader.remoteSource(source.id());
        var ids = new LinkedHashSet<>(source.concepts());
        var sourceIds = new HashSet<String>();
        for (var row : source.rows())
            if ("source".equals(row.get("record_type"))) {
                String id = text(row, "id");
                ids.add(id);
                sourceIds.add(id);
            }

        var anchors = List.copyOf(ids);
        var seenEdges = new HashSet<String>();
        var assertions = new ArrayList<Map<String, Object>>();
        int offset = 0;
        while (offset < anchors.size()) {
            int start = offset;
            offset = reader.reviewDetailWindow(window -> {
                int index = start;
                do {
                    deadline(end);
                    String id = anchors.get(index);
                    try {
                        var concept = !remote && source.concepts().contains(id)
                                ? require(window, id, "concept_leaf", "concept_branch") : null;
                        // Read both directions before emitting anything. An anchor that
                        // runs out of space can then be retried in a fresh window.
                        var edges = new ArrayList<>(window.localTypedEdges(id, true));
                        edges.addAll(window.localTypedEdges(id, false));
                        if (concept != null) {
                            addBody(rows, m("record_type", "concept", "id", id, "concept_type", type(concept)),
                                    "body", text(concept, "node_content"));
                            for (var term : terms(concept))
                                rows.add(m("record_type", "vocabulary", "concept_id", id, "value", term));
                        }
                        for (var edge : edges) {
                            if (!seenEdges.add(text(edge, "id"))) continue;
                            var props = obj(edge.get("properties"));
                            for (var assertion : Bindings.assertions(edge)) {
                                if (list(assertion.getOrDefault("evidence", List.of())).stream()
                                        .noneMatch(sourceIds::contains)) continue;
                                assertions.add(m("record_type", "assertion", "witness_id", edge.get("id"),
                                        "kind", edge.get("label"), "out", edge.get("out"), "in", edge.get("in"),
                                        "role", props.get("concept_role"), "evidence", assertion.get("evidence")));
                            }
                        }
                    } catch (Failure limit) {
                        if (!"WORK_LIMIT".equals(limit.code) || index == start) throw limit;
                        break;
                    }
                    index++;
                } while (index < anchors.size() && !window.recallSliceFull());
                return index;
            });
        }
        rows.addAll(assertions);
        return rows;
    }

    private boolean fits(List<Map<String, Object>> records, Map<String, Object> next) {
        int available = responseBytes - 1100;
        int size = Json.bytes(next) + 1;
        if (size > available) fail("RESULT_TOO_LARGE", "One review record exceeds the response budget");
        return Json.bytes(records) + size <= available;
    }

    private String cursor(String key, String tool, String principal, int offset) {
        return journal.cursor(key, offset, 0, principal, tool, "semantic-maintenance",
                System.currentTimeMillis() + 3_600_000);
    }

    private Tree requireTree(BulkGraph.Reader reader, String id, String expected, long end, boolean exactText) {
        var current = tree(reader, id, end, exactText);
        if (current == null || (expected != null && !expected.equals(current.revision())))
            fail("REVIEW_CONFLICT", "Source publication or binding revision changed. List and inspect again.");
        return current;
    }

    static String reviewId(String source, String revision) {
        return TypedIds.hashFields("n2-semantic-review-v1", source, revision);
    }

    private Map<String, Object> review(Map<String, Object> request, String principal, long end) {
        fields(request, "operation_id", "source_id", "expected_review_revision", "outcome", "concepts", "assertions");
        String operation = text(request, "operation_id");
        String scope = Bindings.operationScope(graph.target(), principal, REVIEW, operation);
        String source = sourceId(request, "source_id");
        String expected = text(request, "expected_review_revision");
        String outcome = text(request, "outcome");
        var definitions = objects(request.getOrDefault("concepts", List.of()));
        var assertions = objects(request.get("assertions"));
        if (!(assertions.isEmpty() ? "reviewed_no_assertions" : "asserted").equals(outcome)
                || (assertions.isEmpty() && !definitions.isEmpty()))
            fail("INVALID_REQUEST", "Review outcome must match whether assertions are present");
        boolean contentReview = SourceAnnotations.contentReview(request);
        if (contentReview
                && (assertions.isEmpty()
                        || !assertions.stream().allMatch(assertion -> SourceAnnotations.assertion(assertion)
                                || "category".equals(assertion.get("kind")))))
            fail("INVALID_REQUEST", "A content-addressed review requires source annotations or categories");
        boolean lightweightAbstention =
                assertions.isEmpty()
                        && definitions.isEmpty()
                        && "reviewed_no_assertions".equals(outcome)
                        && SourceIds.canonical(expected);
        record Plan(String revision, Map<String, Object> unit, Map<String, Object> result) {}
        var plan = graph.read(reader -> {
            String marker = reviewId(source, expected);
            String receipt = TypedIds.hashFields("n2-semantic-review-receipt-v1", scope);
            var old = reader.node(marker);
            if (old != null && !"_n2_semantic_review".equals(type(old)))
                fail("INTEGRITY", "Review completion address is occupied");
            boolean firstOperation = old == null || scope.equals(old.get("n2_operation_id"));
            String resultId = firstOperation ? marker : TypedIds.hashFields("n2-semantic-review-result-v1", scope);
            var previous = firstOperation ? old : reader.node(resultId);
            if (reader.node(receipt) != null) {
                if (previous == null || !scope.equals(previous.get("n2_operation_id"))
                        || !hash(request).equals(previous.get("manifest_hash")))
                    fail("REVIEW_CONFLICT", "Review operation ID binds a different request");
                return new Plan(reader.revision(), null, Json.object(text(previous, "node_content")));
            }
            if (previous != null) fail("RECOVERY_NEEDED", "Review result has no verified receipt");
            var tree =
                                    contentReview
                                            ? publishedRootTree(reader, source, expected)
                                            : lightweightAbstention
                                                    ? abstentionTree(reader, source, expected)
                            : requireTree(reader, source, expected, end, false);
            var write = new ReviewPlan(reader, tree, end, operation, scope, definitions);
            for (var assertion : assertions) write.add(assertion, contentReview);
            var result = write.result(marker, receipt, outcome);
            write.nodes.add(m("node_id", resultId, "node_type", "_n2_semantic_review",
                    "n2_operation_id", scope, "manifest_hash", hash(request), "node_content", Json.string(result)));
            var unit = unit(receipt, write.nodes, new ArrayList<>(write.edges.values()), List.of());
            unit.put("concept_contract", conceptContract);
            unit.put("updates", write.nodeUpdates);
            unit.put("edge_updates", new ArrayList<>(write.edgeUpdates.values()));
            unit.remove("hash");
            unit.put("hash", hash(unit));
            if (Json.bytes(result) > responseBytes - 1100)
                fail("RESULT_TOO_LARGE", "A complete review result must fit the MCP response budget");
            return new Plan(reader.revision(), unit, result);
        });
        if (plan.unit() != null) {
            graph.validateUnit(plan.unit());
            graph.commit(plan.unit(), plan.revision());
        }
        return plan.result();
    }

    private static Tree publishedRootTree(BulkGraph.Reader reader, String root, String revision) {
        var node = require(reader, root, "source_root");
        SourceLifecycle.published(reader, node);
        return new Tree(root, revision, List.of(), Set.of());
    }

    private Tree abstentionTree(BulkGraph.Reader reader, String source, String expected) {
        if (!Namespaces.current().readable(source))
            fail("NAMESPACE_DENIED", "Source is outside the current graph view");
        var root = reader.node(source);
        if (root == null || !"source_root".equals(type(root)))
            fail("REVIEW_CONFLICT", "Inspected source root is no longer available");
        // The caller already inspected this exact qualified review revision. An
        // abstention adds no semantic assertion and needs no second full-tree
        // hydration. If the source or a binding changes late, the new revision is
        // independently eligible for review and the upper layer can recover.
        return new Tree(source, expected, List.of(), Set.of());
    }

    private final class ReviewPlan {
        private final BulkGraph.Reader reader;
        private final Tree source;
        private final long end;
        private final String operation, scope;
        private final List<Map<String, Object>> nodes = new ArrayList<>(), nodeUpdates = new ArrayList<>();
        private final Map<String, Map<String, Object>> edges = new TreeMap<>(), edgeUpdates = new TreeMap<>();
        private final Map<String, String> aliases = new TreeMap<>();
        private final Set<String> conceptIds = new TreeSet<>(), usedAliases = new HashSet<>();
        private final Set<String> evidenceChecked = new HashSet<>();
        private final Map<String, Map<String, Object>> created = new TreeMap<>(), originals = new TreeMap<>();

        ReviewPlan(BulkGraph.Reader reader, Tree source, long end, String operation, String scope,
                   List<Map<String, Object>> definitions) {
            this.reader = reader;
            this.source = source;
            this.end = end;
            this.operation = operation;
            this.scope = scope;
            evidenceChecked.add(source.id());
            for (var definition : definitions) {
                deadline(end);
                fields(definition, "ref", "body", "node_type", "language");
                String alias = text(definition, "ref");
                if (SourceIds.canonical(alias)) fail("INVALID_REQUEST", "Concept aliases cannot be qualified IDs");
                String type = (String) definition.getOrDefault("node_type", "concept_leaf");
                String body = TypedIds.storedConceptBody(text(definition, "body"));
                if (!(definition.getOrDefault("language", "und") instanceof String suppliedLanguage))
                    throw new Failure("INVALID_REQUEST", "Concept language must be a string");
                String language = TypedIds.conceptLanguage(suppliedLanguage);
                String id = TypedIds.concept(type, language, body);
                if (aliases.putIfAbsent(alias, id) != null) fail("INVALID_REQUEST", "Duplicate concept alias");
                var original = reader.node(id);
                if (original != null) {
                    TypedIds.verifyConcept(original);
                    TypedConcepts.validateMetadata(original);
                    originals.putIfAbsent(id, original);
                }
                var base = created.getOrDefault(id, original == null
                        ? m("node_id", id, "node_type", type, "node_content", body,
                                "n2_concept_contract", conceptContract, "n2_namespace", conceptContract,
                                "concept_language", language, "n2_operation_id", operation)
                        : original);
                var lexicon = vocabulary(List.of(m("term", body, "language", language, "relation", "synonym")));
                created.put(id, TypedConcepts.withAssertions(base, lexicon, operation));
            }
        }

        private String concept(String ref) {
            String id = aliases.get(ref);
            if (id == null) {
                id = sourceId(m("id", ref), "id");
                if (!Namespaces.current().readable(id)) fail("NAMESPACE_DENIED", "Concept is outside the current graph view");
                var node = require(reader, id, "concept_leaf", "concept_branch");
                TypedIds.verifyConcept(node);
            } else usedAliases.add(ref);
            conceptIds.add(id);
            return id;
        }

        private String occurrence(Map<String, Object> assertion, String key, Set<String> evidence) {
            String id = sourceId(assertion, key);
            if (!Namespaces.current().readable(id)) fail("NAMESPACE_DENIED", "Occurrence is outside the current graph view");
            var occurrence = require(reader, id, "source_root", "source_branch", "source_leaf");
            if (!evidence.contains(SourceLifecycle.root(reader, occurrence)))
                fail("INVALID_REQUEST", "The parent root of each ordered occurrence must be supplied as evidence");
            return id;
        }

        private String categorySource(Map<String, Object> assertion) {
            String narrower = text(assertion, "narrower");
            if (!SourceIds.canonical(narrower) || !Namespaces.current().readable(narrower)) return null;
            var node = reader.node(narrower);
            if (!Bindings.source(node)) return null;
            if (!source.id().equals(SourceLifecycle.root(reader, node)))
                fail("INVALID_REQUEST", "The categorized source node must belong to the reviewed source tree");
            return narrower;
        }

        void add(Map<String, Object> assertion, boolean contentReview) {
            deadline(end);
            String kind = text(assertion, "kind");
            boolean annotation = SourceAnnotations.assertion(assertion);
            String categorySource = "category".equals(kind) ? categorySource(assertion) : null;
            if (contentReview && !annotation && categorySource == null)
                fail("INVALID_REQUEST", "A content-addressed category must categorize a node in the reviewed source tree");
            var evidence = new TreeSet<String>();
            for (Object item : list(assertion.get("evidence"))) {
                String id = sourceId(m("id", item), "id");
                if (annotation || categorySource != null) publishedRootTree(reader, id, "content:" + id);
                else if (evidenceChecked.add(id)) requireTree(reader, id, null, end, false);
                evidence.add(id);
            }
            if (!evidence.contains(source.id()))
                fail("INVALID_REQUEST", "Each assertion must cite the inspected reviewed source");
            String out, in, role = "";
            switch (kind) {
                case SourceAnnotations.KIND -> {
                    fields(assertion, "kind", "role", "concept", "evidence", "external_refs");
                    out = source.id();
                    in = concept(text(assertion, "concept"));
                    role = text(assertion, "role");
                    if (!SourceAnnotations.ROLES.contains(role))
                        fail("INVALID_REQUEST", "Unknown source annotation role");
                    if ("provenance_concept".equals(role) && !Namespaces.current().owned(in))
                        fail(
                                "NAMESPACE_DENIED",
                                "Only the owning namespace may declare a provenance concept");
                }
                case "composition" -> {
                    fields(assertion, "kind", "whole", "component", "role", "evidence");
                    role = text(assertion, "role");
                    if (!roles.contains(role)) fail("INVALID_REQUEST", "Unknown composition role");
                    out = concept(text(assertion, "whole"));
                    in = concept(text(assertion, "component"));
                }
                case "category" -> {
                    fields(assertion, "kind", "narrower", "broader", "evidence");
                    out = categorySource == null ? concept(text(assertion, "narrower")) : categorySource;
                    in = concept(text(assertion, "broader"));
                }
                case "ordering" -> {
                    fields(assertion, "kind", "earlier", "later", "evidence");
                    out = occurrence(assertion, "earlier", evidence);
                    in = occurrence(assertion, "later", evidence);
                }
                default -> throw new Failure("INVALID_REQUEST", "Unknown semantic assertion kind");
            }
            if (out.equals(in)) fail("INVALID_REQUEST", "Semantic assertion endpoints must be distinct");
            String id =
                    annotation
                            ? TypedIds.hashFields("n2-root-annotation-v1", role, out, in)
                            : TypedIds.hashFields("n2-semantic-assertion-v1", kind, role, out, in);
            String label = annotation ? "category" : kind;
            var old = reader.edge(id);
            if (old != null && (!(annotation ? SourceAnnotations.edge(old) : typedEdge(old))
                            || !out.equals(old.get("out")) || !in.equals(old.get("in"))
                    || !label.equals(old.get("label")) || !role.equals(obj(old.get("properties")).get("concept_role"))))
                fail("RELATIONSHIP_CONFLICT", "The deterministic witness identity is occupied");
            var previous = edgeUpdates.containsKey(id) ? obj(edgeUpdates.get(id).get("after")) : edges.get(id);
            var current = previous == null ? old : previous;
            var props = current == null
                    ? m("edge_type",
                                    label,
                                    "n2_relation_kind",
                                    annotation ? SourceAnnotations.KIND : "semantic_assertion",
                            "concept_role", role, "n2_operation_id", operation)
                    : new LinkedHashMap<>(obj(current.get("properties")));
            var claims = new TreeMap<String, Map<String, Object>>();
            if (current != null)
                for (var claim : Bindings.assertions(current)) claims.put(hash(claim), claim);
            var support = m("operation_id", operation, "operation_scope", scope, "evidence", new ArrayList<>(evidence));
            if (annotation) support.put("external_refs", SourceAnnotations.references(assertion));
            claims.put(hash(support), support);
            props.put("n2_assertions", Json.string(new ArrayList<>(claims.values())));
            var after = m("id", id, "out", out, "in", in, "label", label, "properties", props);
            if (old == null) edges.put(id, after);
            else edgeUpdates.put(id, m("id", id, "before_hash", hash(old), "after", after,
                    "set", m("n2_assertions", props.get("n2_assertions"))));
        }

        Map<String, Object> result(String marker, String receipt, String outcome) {
            if (!usedAliases.equals(aliases.keySet())) fail("INVALID_REQUEST", "Unused concept definition");
            created.forEach((id, after) -> {
                var old = originals.get(id);
                if (old == null) nodes.add(after);
                else if (!hash(old).equals(hash(after))) {
                    var set = m();
                    after.forEach((k, v) -> { if (!Objects.equals(v, old.get(k))) set.put(k, v); });
                    nodeUpdates.add(m("id", id, "before_hash", hash(old), "set", set, "after", after));
                }
            });
            var witnesses = new TreeSet<>(edges.keySet());
            witnesses.addAll(edgeUpdates.keySet());
            return m("contract", CONTRACT, "status", "complete", "operation_id", operation,
                    "effects", "verified", "source_id", source.id(), "review_revision", source.revision(),
                    "review_id", marker, "receipt_id", receipt, "outcome", outcome,
                    "concept_ids", new ArrayList<>(conceptIds), "concept_aliases", aliases, "witness_ids", new ArrayList<>(witnesses));
        }
    }

    public static boolean typedEdge(Map<String, Object> edge) {
        return TYPED_EDGE_ROLES.contains(edge.get("label"))
                && "semantic_assertion".equals(obj(edge.get("properties")).get("n2_relation_kind"));
    }
}
