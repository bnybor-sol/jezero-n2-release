// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.ManagementService;

/** Occurrence provenance lives alongside a published root, independent of its content tree. */
public final class SourceMetadata {
    public static final String READ = "get_source_metadata";
    public static final String BACKFILL = "backfill_source_metadata";
    public static final String LIST_ROOTS = "list_source_roots";
    static final String INSERT_FIELD = "source_metadata";
    static final String PUBLICATION_TIME = "publication_time";
    private static final String TYPE = "source_occurrence_metadata";
    private static final int PAGE_ROWS = 16;
    private static final Set<String> PRECISIONS = Set.of("day", "minute", "second", "millisecond", "instant");

    private SourceMetadata() {}

    private static Map<String, Object> stringSchema() {
        return m("type", "string", "minLength", 1);
    }

    private static Map<String, Object> objectSchema(Map<String, Object> properties, String... required) {
        return m("type", "object", "properties", properties,
                "required", List.of(required), "additionalProperties", false);
    }

    static Map<String, Object> fieldsSchema(boolean historical) {
        var string = stringSchema();
        var timestamp = objectSchema(m("value", string, "basis", string,
                "precision", m("enum", PRECISIONS.stream().sorted().toList()),
                "estimated", m("type", "boolean")), "value", "basis", "precision", "estimated");
        var properties = m("content_timestamp", timestamp,
                "ingestion_origin", objectSchema(m("connector", string, "import_run", string, "basis", string)),
                "content_origin", objectSchema(m("actor", string, "system", string, "locator", string)));
        if (historical) properties.put("ingestion_timestamp", timestamp);
        return objectSchema(properties);
    }

    public static Map<String, Object> readSchema() {
        var string = stringSchema();
        return m("oneOf", List.of(
                objectSchema(m("namespace", string, "source_id", string, "after_occurrence_id", string), "source_id"),
                objectSchema(m("namespace", string, "source_id", string, "content_origin_locators",
                        m("type", "array", "minItems", 1, "uniqueItems", true, "items", string)),
                        "source_id", "content_origin_locators")));
    }

    static Map<String, Object> listSchema() {
        return objectSchema(m("namespace", stringSchema(), "cursor", m("type", "string", "minLength", 1)));
    }

    static Map<String, Object> listRoots(BulkGraph.Reader reader, List<String> candidates,
                                         int limit, int bytes, long end, BulkJournal journal, String principal) {
        var records = new ArrayList<Map<String, Object>>();
        var result = m("contract", CONTRACT, "status", "complete",
                "namespace", Namespaces.current().primary, "records", records, "cursor", null);
        if (candidates.isEmpty()) return result;

        long expires = System.currentTimeMillis() + 3_600_000;
        // Owned root IDs have equal length, so any candidate gives the continuation envelope size.
        int size = Json.bytes(result) + Json.bytes(rootCursor(journal, candidates.getFirst(), principal, expires));
        int scanned = 0;
        for (String id : candidates) {
            if (scanned == limit || (scanned > 0 && deadlineReached(end))) break;
            deadline(end);
            if (listedRoot(reader, id)) {
                var record = m("source_id", id, "source_revision", "content:" + id);
                int rowSize = Json.bytes(record) + 1;
                if (size + rowSize > bytes) {
                    if (records.isEmpty()) fail("RESULT_TOO_LARGE", "One source root exceeds the response budget");
                    break;
                }
                records.add(record);
                size += rowSize;
            }
            scanned++;
        }
        if (scanned < candidates.size())
            result.put("cursor", rootCursor(journal, candidates.get(scanned - 1), principal, expires));
        return result;
    }

    private static boolean listedRoot(BulkGraph.Reader reader, String id) {
        if (!Namespaces.current().owned(id)) return false;
        var root = reader.node(id);
        if (root == null) return false;
        if (!"source_root".equals(type(root)) || !id.equals(SourceLifecycle.root(reader, root)))
            fail("INTEGRITY", "Invalid source root in the local inventory");
        try {
            SourceLifecycle.published(reader, root, false);
            return true;
        } catch (Failure failure) {
            if (!"INCOMPLETE_TREE".equals(failure.code)) throw failure;
            return false;
        }
    }

    private static String rootCursor(BulkJournal journal, String after, String principal, long expires) {
        return journal.cursor(after, 0, 0, principal, LIST_ROOTS, Namespaces.current().primary, expires);
    }

    public static Map<String, Object> backfillSchema() {
        var string = stringSchema();
        var intent = objectSchema(m("namespace", string, "operation_id", string,
                "source_id", string, "expected_source_revision", string, "occurrence_key", string,
                "source_metadata", fieldsSchema(true)),
                "operation_id", "source_id", "expected_source_revision", "occurrence_key", "source_metadata");
        var controls = objectSchema(m("namespace", string, "operation_id", string,
                "status", m("const", true), "resume", m("const", true)), "operation_id");
        controls.put("anyOf", List.of(m("required", List.of("status")), m("required", List.of("resume"))));
        return m("oneOf", List.of(intent, controls));
    }

    static void validateInsert(Map<String, Object> tree) {
        if (tree.containsKey(INSERT_FIELD)) validate(obj(tree.get(INSERT_FIELD)), false);
    }

    private static String string(Map<String, Object> value, String key) {
        String result = text(value, key);
        if (result.isBlank()) fail("INVALID_REQUEST", key + " must be nonblank");
        SourceIds.unicode(result);
        return result;
    }

    private static void validate(Map<String, Object> value, boolean historical) {
        if (historical) fields(value, "content_timestamp", "content_origin", "ingestion_timestamp", "ingestion_origin");
        else fields(value, "content_timestamp", "content_origin", "ingestion_origin");
        for (String name : List.of("content_timestamp", "ingestion_timestamp")) {
            if (!value.containsKey(name)) continue;
            var stamp = obj(value.get(name));
            fields(stamp, "value", "precision", "basis", "estimated");
            String precision = string(stamp, "precision"), time = string(stamp, "value");
            string(stamp, "basis");
            if (!PRECISIONS.contains(precision) || !(stamp.get("estimated") instanceof Boolean))
                fail("INVALID_REQUEST", name + " requires a supported precision and Boolean estimated");
            try {
                if ("day".equals(precision)) LocalDate.parse(time);
                else {
                    if (!time.endsWith("Z")) fail("INVALID_REQUEST", name + " must use a UTC Z suffix");
                    Instant.parse(time);
                }
            } catch (DateTimeParseException invalid) {
                fail("INVALID_REQUEST", name + " does not match its declared date or UTC timestamp");
            }
        }
        for (String name : List.of("content_origin", "ingestion_origin")) {
            if (!value.containsKey(name)) continue;
            var origin = obj(value.get(name));
            if ("content_origin".equals(name)) fields(origin, "actor", "system", "locator");
            else fields(origin, "connector", "import_run", "basis");
            if (origin.isEmpty()) fail("INVALID_REQUEST", name + " must have a value or be omitted");
            for (String key : origin.keySet()) string(origin, key);
        }
    }

    static void stageInsert(ManagedGraph graph, ManagedGraph.Write write) {
        for (var tree : objects(obj(write.state.get("request")).get("trees")))
            stageInsert(graph, write, SourceIdentity.root(tree), text(tree, "tree_ref"),
                    obj(tree.getOrDefault(INSERT_FIELD, m())));
    }

    static void stageInsert(ManagedGraph graph, ManagedGraph.Write write, String root, String ref,
                            Map<String, Object> supplied) {
        String writer = TypedIds.securityPrincipal(Namespaces.current().primary, text(write.state, "principal"));
        String key = write.id + "/" + ref;
        var origin = m(WriteProvenance.PRINCIPAL, writer);
        origin.putAll(obj(supplied.getOrDefault("ingestion_origin", m())));
        var body = m("source_id", root, "kind", "ingest", "ingestion_origin", origin,
                "content_origin", supplied.get("content_origin"),
                "content_timestamp", supplied.get("content_timestamp"), "publication_operation", write.id);
        stage(graph, root, "ingest", key, body, write.id);
    }

    static boolean alreadyRecorded(BulkGraph.Reader reader, String root, Map<String, Object> supplied) {
        if (supplied.isEmpty()) return true;
        return reader.find("lookup_key", lookup(root)).stream()
                .filter(node -> TYPE.equals(type(node)))
                .map(node -> Json.object(text(node, "node_content")))
                .anyMatch(record -> root.equals(record.get("source_id"))
                        && supplied.entrySet().stream().allMatch(entry -> {
                            Object actual = record.get(entry.getKey());
                            // The server also stores the authenticated writer on ingestion_origin.
                            if (entry.getKey().equals("ingestion_origin") && actual instanceof Map<?, ?> map)
                                return map.entrySet().containsAll(obj(entry.getValue()).entrySet());
                            return Objects.equals(actual, entry.getValue());
                        }));
    }

    static Map<String, Object> backfill(BulkGraph graph, Map<String, Object> request, String principal) {
        fields(request, "operation_id", "source_id", "expected_source_revision", "occurrence_key", INSERT_FIELD);
        String operation = string(request, "operation_id");
        String root = sourceId(request, "source_id"), occurrence = string(request, "occurrence_key");
        if (!Namespaces.current().owned(root))
            fail("NAMESPACE_DENIED", "Select the root’s owning namespace");
        if (!("content:" + root).equals(request.get("expected_source_revision")))
            fail("CONFLICT", "Source revision does not match the selected content-addressed root");
        var supplied = obj(request.get(INSERT_FIELD));
        validate(supplied, true);
        String writer = TypedIds.securityPrincipal(Namespaces.current().primary, principal);
        var body = m("source_id", root, "kind", "backfill", "occurrence_key", occurrence,
                "ingestion_timestamp", supplied.get("ingestion_timestamp"),
                "ingestion_origin", supplied.get("ingestion_origin"),
                "content_timestamp", supplied.get("content_timestamp"),
                "content_origin", supplied.get("content_origin"), "backfill_writer_principal", writer);
        String scope = Bindings.operationScope(graph.target(), principal, BACKFILL, operation);
        String id = stage(graph, root, "backfill", occurrence, body, scope);
        return m("contract", CONTRACT, "status", "complete", "operation_id", operation,
                "source_id", root, "source_metadata_record_id", id);
    }

    private static String stage(BulkGraph graph, String root, String kind, String occurrence,
                                Map<String, Object> body, String operation) {
        String id = SourceIds.internal(TYPE, root, kind, occurrence);
        var expected = m("node_id", id, "node_type", TYPE, "node_content", ManagementService.canonical(body),
                "lookup_key", List.of(lookup(root)));
        record Preparation(String revision, Map<String, Object> unit) {}
        var preparation = graph.read(reader -> {
            publishedRoot(reader, root);
            var current = reader.node(id);
            if (current != null) {
                if (!SourceIds.compatibleNode(current, expected))
                    fail("CONFLICT", "Occurrence already has different source metadata");
                return null;
            }
            var unit = unit(SourceIds.internal(TYPE, operation, id), List.of(expected), List.of(),
                    checks(reader, List.of(root)));
            return new Preparation(reader.revision(), unit);
        });
        if (preparation != null) {
            graph.validateUnit(preparation.unit());
            graph.commit(preparation.unit(), preparation.revision());
        }
        return id;
    }

    private static Map<String, Object> publishedRoot(BulkGraph.Reader reader, String root) {
        var source = reader.node(root);
        if (source == null || !"source_root".equals(type(source)))
            fail("NOT_FOUND", "No readable published source root at this ID");
        SourceLifecycle.published(reader, source);
        return source;
    }

    private static String lookup(String root) {
        return TypedIds.hashFieldsFor(Namespaces.owner(root), TYPE, root);
    }

    static Map<String, Object> matchLocators(BulkGraph graph, Map<String, Object> request,
                                              ConcurrentMap<String, Set<String>> observations) {
        fields(request, "source_id", "content_origin_locators");
        String root = sourceId(request, "source_id");
        if (!Namespaces.current().owned(root))
            fail("NAMESPACE_DENIED", "Select the root's owning namespace");
        var wanted = new HashSet<String>();
        for (Object item : list(request.get("content_origin_locators"))) {
            if (!(item instanceof String locator) || locator.isBlank() || !wanted.add(locator))
                fail("INVALID_REQUEST", "Content origin locators must be distinct nonblank strings");
            SourceIds.unicode((String) item);
        }
        if (wanted.isEmpty()) fail("INVALID_REQUEST", "Supply at least one content origin locator");

        var observed = observations == null ? null : observations.get(root);
        if (observed == null || wanted.stream().noneMatch(observed::contains)) {
            // A prior miss cannot establish absence after another publication.
            graph.ready();
            observed = graph.read(reader -> {
                publishedRoot(reader, root);
                var locators = new HashSet<String>();
                for (var node : reader.find("lookup_key", lookup(root))) {
                    if (!TYPE.equals(type(node))) continue;
                    var occurrence = Json.object(text(node, "node_content"));
                    if (!root.equals(occurrence.get("source_id")))
                        fail("INTEGRITY", "Occurrence points to a different root");
                    if (occurrence.get("content_origin") instanceof Map<?, ?> origin
                            && origin.get("locator") instanceof String locator) locators.add(locator);
                }
                return locators;
            });
            if (observations != null && !observed.isEmpty())
                observations.computeIfAbsent(root, ignored -> ConcurrentHashMap.newKeySet()).addAll(observed);
        }
        return m("contract", CONTRACT, "status", "complete", "source_id", root,
                "source_revision", "content:" + root, "matches_locator", wanted.stream().anyMatch(observed::contains));
    }

    static String searchTimestamp(BulkGraph.Reader reader, Map<String, Object> root, String clock) {
        var visited = new java.util.HashSet<String>();
        while (root != null) {
            String id = nodeId(root);
            if (!visited.add(id)) fail("INTEGRITY", "Cyclic source version ancestry");
            if ("source".equals(clock) && root.get(SourceIdentity.FIELD) instanceof String identity
                    && Json.object(identity).get("original_timestamp") instanceof String original)
                return original;
            String match = null;
            for (var node : reader.find("lookup_key", lookup(id))) {
                if (!TYPE.equals(type(node))) continue;
                var record = Json.object(text(node, "node_content"));
                if (!id.equals(record.get("source_id"))) fail("INTEGRITY", "Occurrence points to another root");
                if ("publication".equals(clock) && "ingest".equals(record.get("kind"))
                        && record.get("publication_operation") instanceof String op)
                    return reader.sourcePublicationTime(op);
                if ("source".equals(clock) && record.get("content_timestamp") instanceof Map<?, ?> stamp
                        && stamp.get("value") instanceof String time) {
                    if ("ingest".equals(record.get("kind"))) return time;
                    // A historical root can have more than one dated occurrence.
                    // Derive no single source date when those observations disagree.
                    if (match != null && !match.equals(time)) return null;
                    match = time;
                }
            }
            if (match != null || "publication".equals(clock)) return match;
            String predecessor = SourceVersions.predecessor(root);
            root = predecessor == null ? null : reader.node(predecessor);
        }
        return null;
    }

    static Map<String, Object> read(BulkGraph.Reader reader, Map<String, Object> request, int bytes) {
        fields(request, "source_id", "after_occurrence_id");
        String root = sourceId(request, "source_id");
        if (!Namespaces.current().owned(root))
            fail("NAMESPACE_DENIED", "Select the root’s owning namespace");
        String after = request.containsKey("after_occurrence_id") ? sourceId(request, "after_occurrence_id") : "";
        if (!after.isEmpty() && !Namespaces.current().owned(after))
            fail("NAMESPACE_DENIED", "Occurrence position is outside the selected namespace");
        var source = publishedRoot(reader, root);
        var matches = reader.find("lookup_key", lookup(root)).stream()
                .filter(node -> TYPE.equals(type(node)) && nodeId(node).compareTo(after) > 0)
                .sorted(Comparator.comparing(Bulk::nodeId)).toList();
        var records = new ArrayList<Map<String, Object>>();
        var result = m("contract", CONTRACT, "status", "complete", "source_id", root,
                "source_revision", "content:" + root, "source_root_writer_principal", source.get(WriteProvenance.PRINCIPAL),
                "occurrences", records, "next_after_occurrence_id", null);
        var identity = SourceIdentity.stored(source);
        if (identity != null) result.put("source_identity", identity);
        String predecessor = SourceVersions.predecessor(source);
        String successor = SourceVersions.successor(reader, root);
        if (predecessor != null) result.put(SourceVersions.REPLACES, predecessor);
        if (successor != null) result.put("replaced_by", successor);
        int size = Json.bytes(result) + 256;
        for (var match : matches) {
            var record = Json.object(text(match, "node_content"));
            if (!root.equals(record.get("source_id"))) fail("INTEGRITY", "Occurrence points to a different root");
            record.put("occurrence_id", nodeId(match));
            if (record.remove("publication_operation") instanceof String op) {
                String observed = reader.sourcePublicationTime(op);
                record.put("ingestion_timestamp", observed == null ? null
                        : m("value", observed, "basis", "server_publication", "precision", "instant", "estimated", false));
            }
            size += Json.bytes(record) + 1;
            if (records.size() == PAGE_ROWS || size > bytes && !records.isEmpty()) break;
            if (size > bytes) fail("RESULT_TOO_LARGE", "One metadata occurrence exceeds the response budget");
            records.add(record);
        }
        if (records.size() < matches.size())
            result.put("next_after_occurrence_id", records.getLast().get("occurrence_id"));
        return result;
    }
}
