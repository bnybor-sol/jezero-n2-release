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

package us.solkirkman.jezero.bulk;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.ManagementService;

import java.text.Normalizer;
import java.util.*;
import java.util.regex.Pattern;

public final class Bulk {
    public static final String API_REVISION = "n2-namespaces-v3";

    private Bulk() {}

    public static final String CONTRACT = "n2-bulk-v6";
    public static final String SOURCE_RESULTS = "get_source_results";
    public static final String LOOKUP_TERMS = "lookup_search_terms";

    public static boolean isRecall(String tool) {
        return "get_source_concept_paths".equals(tool) || SOURCE_RESULTS.equals(tool);
    }

    public static final Set<String> LEXICAL = Set.of("synonym", "antonym");
    private static final Pattern OUTER_WHITESPACE = Pattern.compile("(?U)^\\s+|\\s+$");
    private static final Pattern WHITESPACE = Pattern.compile("(?U)\\s+");

    public static class Failure extends RuntimeException {
        public final String code;
        private final Map<String, Object> details;

        public Failure(String code, String message) {
            this(code, message, Map.of());
        }

        protected Failure(String code, String message, Map<String, Object> details) {
            super(message);
            this.code = code;
            this.details = details;
        }

        Map<String, Object> problem() {
            var problem = m("code", code, "message", getMessage());
            problem.putAll(details);
            return problem;
        }
    }

    public static void fail(String code, String message) {
        throw new Failure(code, message);
    }

    public static Map<String, Object> m(Object... pairs) {
        var m = new LinkedHashMap<String, Object>();
        for (int i = 0; i < pairs.length; i += 2) m.put((String) pairs[i], pairs[i + 1]);
        return m;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> obj(Object v) {
        if (!(v instanceof Map<?, ?>)) fail("INVALID_REQUEST", "Expected an object");
        return (Map<String, Object>) v;
    }

    @SuppressWarnings("unchecked")
    public static List<Object> list(Object v) {
        if (!(v instanceof List<?>)) fail("INVALID_REQUEST", "Expected an array");
        return (List<Object>) v;
    }

    public static List<Map<String, Object>> objects(Object v) {
        return list(v).stream().map(Bulk::obj).toList();
    }

    public static String text(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (!(v instanceof String s) || s.isBlank())
            fail("INVALID_REQUEST", "Nonempty string required: " + key);
        return (String) v;
    }

    public static void fields(Map<String, Object> m, String... allowed) {
        var keys = Set.of(allowed);
        for (var k : m.keySet())
            if (!keys.contains(k)) fail("INVALID_REQUEST", "Unknown field: " + k);
    }

    public static String id(Map<String, Object> m, String key) {
        String s = text(m, key);
        try {
            Namespaces.owner(s);
            return s;
        } catch (IllegalArgumentException e) {
            fail("INVALID_ID", "Expected a namespace-qualified SHA-256 ID: " + key);
            return null;
        }
    }

    public static String sourceId(Map<String, Object> value, String key) {
        String text = text(value, key);
        if (!SourceIds.canonical(text))
            fail("INVALID_ID", "Expected a canonical typed SHA-256 identity: " + key);
        return text;
    }

    public static String trim(String s) {
        return OUTER_WHITESPACE.matcher(s).replaceAll("");
    }

    public static String normalize(String s) {
        return Normalizer.normalize(s, Normalizer.Form.NFKC)
                .toLowerCase(Locale.ROOT)
                .transform(value -> WHITESPACE.matcher(value).replaceAll(" "))
                .strip();
    }

    public static String termKey(String term, String language) {
        return Json.string(List.of(normalize(language), normalize(term)));
    }

    public static String hash(Object value) {
        String owner = Namespaces.current().primary;
        if (value instanceof Map<?, ?> m) {
            Object id = m.containsKey("node_id") ? m.get("node_id") : m.get("id");
            if (id instanceof String x)
                try {
                    owner = Namespaces.owner(x);
                } catch (IllegalArgumentException ignored) {
                }
        }
        return Namespaces.digest(
                owner,
                ManagementService.canonical(value)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    // A managed source append retains the last invalidating revision and gets its own
    // full CAS revision. Earlier releases treat the whole string as an opaque revision.
    public static String sourceObservationBase(String revision) {
        int split = revision.indexOf('/');
        return split < 0 ? revision : revision.substring(0, split);
    }

    public static String nextManagedRevision(String previous, boolean sourceAppend) {
        return sourceAppend ? sourceObservationBase(previous) + "/" + uuid() : uuid();
    }

    public static String uuid() {
        return Namespaces.current().primary + UUID.randomUUID();
    }

    public static String type(Map<String, Object> node) {
        return String.valueOf(node.get("node_type"));
    }

    public static String nodeId(Map<String, Object> node) {
        return text(node, "node_id");
    }

    public static Map<String, Object> require(BulkGraph.Reader r, String id, String... types) {
        var n = r.node(id);
        if (n == null) fail("CONFLICT", "Missing or forbidden node: " + id);
        if (!Set.of(types).contains(type(n))) fail("WRONG_TYPE", "Wrong node type for " + id);
        if (Set.of(
                                "source_root",
                                "source_branch",
                                "source_leaf",
                                "source_edge",
                                "concept_leaf",
                                "concept_branch")
                        .contains(type(n))
                && !SourceIds.canonical(nodeId(n)))
            fail("INVALID_ID", "Unsupported noncanonical node identity in prototype data");
        TypedIds.verifyConcept(n);
        return n;
    }

    public static boolean hasChildren(BulkGraph.Reader reader, Map<String, Object> node) {
        String family =
                type(node).equals("source_leaf")
                        ? "source_edge"
                        : type(node).equals("concept_leaf") ? "concept_edge" : null;
        return family != null && reader.hasEdge(nodeId(node), true, family);
    }

    public static Map<String, Object> visible(Map<String, Object> n) {
        var row = m("id", nodeId(n), "type", type(n), "content", n.getOrDefault("node_content", ""));
        if (Bindings.concept(n))
            row.put("language", n.get("concept_language"));
        return row;
    }

    static long workDeadline(int milliseconds) {
        return milliseconds == 0 ? Long.MAX_VALUE : System.nanoTime() + milliseconds * 1_000_000L;
    }

    static boolean deadlineReached(long end) {
        return end != Long.MAX_VALUE && System.nanoTime() - end >= 0;
    }

    public static void deadline(long end) {
        if (deadlineReached(end)) fail("WORK_LIMIT", "Execution deadline reached");
    }

    public static List<Map<String, Object>> vocabulary(Object input) {
        var out = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        for (var v : objects(input)) {
            fields(v, "term", "relation", "language");
            String term = trim(text(v, "term")),
                    relation = text(v, "relation"),
                    lang = (String) v.getOrDefault("language", "");
            if (normalize(term).isEmpty()) fail("INVALID_REQUEST", "Empty normalized lookup term");
            if (!LEXICAL.contains(relation))
                fail("INVALID_REQUEST", "Vocabulary relation must be synonym or antonym");
            var item =
                    m(
                            "term",
                            term,
                            "relation",
                            relation,
                            "language",
                            lang,
                            "key",
                            termKey(term, lang));
            if (seen.add(hash(item))) out.add(item);
        }
        out.sort(Comparator.comparing(Bulk::hash));
        return out;
    }

    public static List<Map<String, Object>> terms(Map<String, Object> n) {
        return objects(Json.parse((String) n.getOrDefault("vocabulary", "[]")));
    }

    public static boolean punctuationOnly(String text) {
        return text.codePoints()
                .allMatch(
                        c -> {
                            int t = Character.getType(c);
                            return Character.isWhitespace(c)
                                    || t == Character.CONNECTOR_PUNCTUATION
                                    || t == Character.DASH_PUNCTUATION
                                    || t == Character.START_PUNCTUATION
                                    || t == Character.END_PUNCTUATION
                                    || t == Character.INITIAL_QUOTE_PUNCTUATION
                                    || t == Character.FINAL_QUOTE_PUNCTUATION
                                    || t == Character.OTHER_PUNCTUATION;
                        });
    }

    public static Map<String, Object> node(
            String id, String type, String content, String operation) {
        return m(
                "node_id",
                id,
                "node_type",
                type,
                "node_content",
                content,
                "n2_operation_id",
                operation,
                "n2_namespace",
                CONTRACT);
    }

    public static Map<String, Object> edgeImage(Map<String, Object> edge) {
        var value = new LinkedHashMap<>(edge);
        value.remove("_existing");
        return value;
    }

    public static Map<String, Object> unit(
            String receipt,
            List<Map<String, Object>> nodes,
            List<Map<String, Object>> edges,
            List<Map<String, Object>> checks) {
        var u = m("receipt", receipt, "nodes", nodes, "edges", edges, "checks", checks);
        u.put("hash", hash(u));
        return u;
    }

    public static long sourceIndex(Object value) {
        if (!(value instanceof Number)) {
            fail("INTEGRITY", "source_index must be a nonnegative integer");
            return 0;
        }
        try {
            long n = new java.math.BigDecimal(value.toString()).longValueExact();
            if (n < 0) throw new ArithmeticException();
            return n;
        } catch (RuntimeException e) {
            fail("INTEGRITY", "source_index must be a nonnegative integer");
            return 0;
        }
    }

    public static List<Map<String, Object>> checks(BulkGraph.Reader r, Collection<String> ids) {
        var out = new ArrayList<Map<String, Object>>();
        for (var id : ids) {
            var n = r.node(id);
            if (n == null) fail("CONFLICT", "Missing node: " + id);
            out.add(m("id", id, "hash", hash(n)));
            if (Bindings.source(n) && SourceIds.canonical(id)) {
                String root = SourceLifecycle.root(r, n);
                var marker = r.node(SourceIds.marker(root));
                if (marker == null || !"complete".equals(marker.get("lifecycle")))
                    fail("INCOMPLETE_TREE", "Source tree is not complete");
                if (out.stream().noneMatch(x -> SourceIds.marker(root).equals(x.get("id"))))
                    out.add(m("id", SourceIds.marker(root), "hash", hash(marker)));
            }
        }
        return out;
    }

    public static final String INGEST = "ingest_source_trees";
    public static final String ASSERT_SYNONYM = "assert_concept_synonym";

    static boolean booleanOption(Map<String, Object> request, String name, boolean fallback) {
        Object value = request.getOrDefault(name, fallback);
        if (!(value instanceof Boolean)) fail("INVALID_REQUEST", name + " must be boolean");
        return (Boolean) value;
    }

    public static Map<String, Object> schema(String tool) {
        var namespace = m("type", "string", "pattern", "^[A-Za-z_][A-Za-z0-9_]{0,127}$");
        if (INGEST.equals(tool)) return NestedIngestion.schema(namespace);
        if (SourceMetadata.READ.equals(tool)) return SourceMetadata.readSchema();
        if (ASSERT_SYNONYM.equals(tool)) {
            var id = m("type", "string", "minLength", 1);
            return m("type", "object", "properties", m("namespace", namespace, "operation_id", id,
                    "endpoints", m("type", "array", "minItems", 2, "maxItems", 2, "items", id),
                    "evidence", m("type", "array", "minItems", 1, "items", id),
                    "status", m("const", true), "resume", m("const", true)),
                    "required", List.of("operation_id"), "additionalProperties", false);
        }
        if (LOOKUP_TERMS.equals(tool)) {
            var term = m("type", "object", "properties", m(
                    "ref", m("type", "string"), "term", m("type", "string"),
                    "language", m("type", "string"),
                    "follow_synonyms", m("type", "boolean", "default", true)),
                    "required", List.of("ref", "term", "language"), "additionalProperties", false);
            return m("type", "object", "properties", m("cursor", m("type", "string"), "namespace", namespace,
                    "terms", m("type", "array", "minItems", 1, "items", term)),
                    "additionalProperties", false, "oneOf",
                    List.of(m("required", List.of("cursor")), m("required", List.of("terms"))));
        }
        var refProps =
                m(
                        "concept_id",
                        m("type", "string"),
                        "new_ref",
                        m("type", "string"),
                        "language",
                        m("type", "string"));
        var synonym = m("type", "object", "properties", refProps, "additionalProperties", false);
        var selectionProps = new LinkedHashMap<>(refProps);
        selectionProps.put("relation", m("type", "string", "enum", List.of("synonym", "antonym")));
        var selection =
                m(
                        "type",
                        "object",
                        "properties",
                        selectionProps,
                        "required",
                        List.of("relation"),
                        "additionalProperties",
                        false);
        var props =
                m(
                        "operation_id",
                        m("type", "string"),
                        "resume",
                        m("type", "boolean"),
                        "status",
                        m("type", "boolean"),
                        "cursor",
                        m("type", "string"));
        if (Set.of("insert_source_trees", "bind_source_concepts").contains(tool)) {
            props.put("on_failure", m("type", "string", "enum", List.of("rollback", "retry")));
            props.put("language", m("type", "string", "minLength", 1));
            props.put("compact", m("type", "boolean"));
            props.put("async", m("type", "boolean", "description",
                    "For a root batch, return after durable queue admission."));
            if (RootBatches.BIND.equals(tool)) props.put("after_insert_batch", m("type", "string",
                    "minLength", 1, "description",
                    "Wait for the specified asynchronous insert batch in this namespace."));
        }
        if (tool.equals("insert_source_trees")) {
            var nav =
                    m(
                            "type",
                            "object",
                            "properties",
                            m(
                                    "op",
                                    m("type", "string", "enum", List.of("push", "sibling", "pop")),
                                    "node_ref",
                                    m("type", "string"),
                                    "content",
                                    m("type", "string"),
                                    "language", m("type", "string", "minLength", 1),
                                    "vocabulary",
                                    m("type", "array", "items", termSchema())),
                            "required",
                            List.of("op"),
                            "additionalProperties",
                            false);
            props.put("source_contract", m("type", "string", "enum", List.of(SourceIds.SCHEME)));
            props.put(
                    "trees",
                    m(
                            "type",
                            "array",
                            "items",
                            m(
                                    "type",
                                    "object",
                                    "properties",
                                    m(
                                            "tree_ref",
                                            m("type", "string"),
                                            "root_ref",
                                            m("type", "string"),
                                            "content",
                                            m("type", "string"),
                                            "language", m("type", "string", "minLength", 1),
                                            "vocabulary",
                                            m("type", "array", "items", termSchema()),
                                            SourceMetadata.INSERT_FIELD,
                                            SourceMetadata.fieldsSchema(false),
                                            "operations",
                                            m("type", "array", "items", nav)),
                                    "required",
                                    List.of("tree_ref", "content", "operations"),
                                    "additionalProperties",
                                    false)));
        } else if (tool.equals("bind_source_concepts")) {
            props.put("source_id", m("type", "string"));
            props.put("bindings", compactBindingsSchema());
            props.put("concept_contract", m("type", "string", "enum",
                    List.of(TypedIds.CONCEPT)));
            props.put(
                    "new_concepts",
                    m(
                            "type",
                            "array",
                            "items",
                            m(
                                    "type",
                                    "object",
                                    "properties",
                                    m(
                                            "ref",
                                            m("type", "string"),
                                            "node_type",
                                            m(
                                                    "type",
                                                    "string",
                                                    "enum",
                                                    List.of("concept_leaf", "concept_branch")),
                                            "content",
                                            m("type", "string"),
                                            "language",
                                            m("type", "string"),
                                            "vocabulary",
                                            m("type", "array", "items", termSchema())),
                                    "required",
                                    List.of("ref", "content"),
                                    "additionalProperties",
                                    false)));
            props.put(
                    "assignments",
                    m(
                            "type",
                            "array",
                            "items",
                            m(
                                    "type",
                                    "object",
                                    "properties",
                                    m(
                                            "ref",
                                            m("type", "string"),
                                            "source_id",
                                            m("type", "string"),
                                            "expected_hash",
                                            m("type", "string"),
                                            "selections",
                                            m(
                                                    "type",
                                                    "array",
                                                    "minItems",
                                                    1,
                                                    "maxItems",
                                                    1,
                                                    "items",
                                                    selection),
                                            "synonyms",
                                            m("type", "array", "items", synonym)),
                                    "required",
                                    List.of("ref", "source_id", "selections"),
                                    "additionalProperties",
                                    false)));
        } else {
            props = m("cursor", m("type", "string"));
            for (String key : List.of("concept_nodes", "source_nodes"))
                props.put(key, seedsSchema());
            props.put(
                    "traversal",
                    m(
                            "type",
                            "object",
                            "properties",
                            m(
                                    "concept_roles",
                                    m("type", "array", "items", m("type", "string")),
                                    "lexical",
                                    m(
                                            "type",
                                            "array",
                                            "items",
                                            m(
                                                    "type",
                                                    "object",
                                                    "properties",
                                                    m(
                                                            "role",
                                                            m(
                                                                    "type",
                                                                    "string",
                                                                    "enum",
                                                                    List.of("synonym", "antonym")),
                                                            "direction",
                                                            m(
                                                                    "type",
                                                                    "string",
                                                                    "enum",
                                                                    List.of("in", "out", "both"))),
                                                    "required",
                                                    List.of("role", "direction"),
                                                    "additionalProperties",
                                                    false)),
                                    "source_siblings",
                                    m("type", "boolean")),
                            "additionalProperties",
                            false));
        }
        if (RootBatches.INSERT.equals(tool))
            RootBatches.addWriteSchema(props, obj(obj(props.get("trees")).get("items")));
        if (RootBatches.BIND.equals(tool))
            RootBatches.addWriteSchema(props, RootBatches.itemSchema(m("source_id", m("type", "string"),
                    "language", props.get("language"), "bindings", props.get("bindings"),
                    "assignments", props.get("assignments"), "new_concepts", props.get("new_concepts")),
                    "source_id"));
        props.put("namespace", namespace);
        var schema = m("type", "object", "properties", props, "additionalProperties", false);
        if (SOURCE_RESULTS.equals(tool) || "get_source_concept_paths".equals(tool)) {
            props.put("threshold", m("type", "number", "exclusiveMinimum", 0, "maximum", 1));
            if (SOURCE_RESULTS.equals(tool)) {
                props.put("include_witnesses", m("type", "boolean"));
                for (String key : List.of("max_roots", "max_bytes"))
                    props.put(key, m("type", "integer", "minimum", 0));
                props.put("search_tree", m("$ref", "#/$defs/searchTree"));
                props.put("source_filter", TreeSearch.filterSchema());
                props.put("antonym_search", m("type", "boolean", "default", true));
                props.put("thesaurus", m("type", "boolean", "default", false));
                props.put(PhraseParents.OPTION, m("type", "boolean", "default", true));
                schema.put("$defs", TreeSearch.definitions());
                var seeds = m("anyOf", List.of(m("required", List.of("concept_nodes")),
                        m("required", List.of("source_nodes"))));
                var seedOptions = List.of("cursor", "concept_nodes", "source_nodes", "traversal",
                        "threshold", "include_witnesses");
                var treeForm = m("required", List.of("search_tree"),
                        "not", m("anyOf", seedOptions.stream().map(k -> m("required", List.of(k))).toList()));
                var seedForm = m("allOf", List.of(seeds, m("not", m("anyOf", List.of(
                        m("required", List.of("cursor")), m("required", List.of("search_tree")),
                        m("required", List.of("source_filter")), m("required", List.of("antonym_search")),
                        m("required", List.of("thesaurus")), m("required", List.of(PhraseParents.OPTION)))))));
                schema.put("oneOf", List.of(
                        m("required", List.of("cursor"), "maxProperties", 2), treeForm, seedForm));
            } else {
                props.put("explain_root", m("type", "string"));
                schema.put("dependentRequired", m("threshold", List.of("explain_root")));
            }
        }
        return schema;
    }

    public static Map<String, Object> sourceResultsSchema() {
        var optionalValue = m("type", List.of("string", "null"));
        var root = m("type", "object", "properties",
                m("source_id", m("type", "string"), "text", m("type", "string"),
                                "source_locator", optionalValue,
                                "original_author", optionalValue,
                                "original_timestamp", optionalValue,
                                "score",
                                m("type", "number"),
                                "witnesses", m("type", "array"),
                                "matched_root_ids", m("type", "array", "uniqueItems", true,
                                        "items", m("type", "string")),
                        "matched_priority_parts", m("type", "array", "items", m("type", "object",
                                "properties", m("path", m("type", "string"),
                                        "priority", m("type", "integer", "minimum", 1)),
                                "required", List.of("path", "priority"), "additionalProperties", false)),
                        "stream", m("enum", List.of("normal", "contrast")),
                        "streams", m("type", "array", "uniqueItems", true,
                                "items", m("enum", List.of("normal", "contrast"))),
                        "antonym_substitutions", m("type", "array", "items", m("type", "object",
                                "properties", m("path", m("type", "string"), "from_concept_id", m("type", "string"),
                                        "to_concept_id", m("type", "string"), "antonym_edge_id", m("type", "string"),
                                        "thesaurus_resource", m("type", "string")),
                                "required", List.of("path", "from_concept_id", "to_concept_id"),
                                "additionalProperties", false)),
                        WriteProvenance.PRINCIPAL, m("type", "string")),
                "required", List.of("source_id", "text", "source_locator", "original_author", "original_timestamp"),
                "additionalProperties", false);
        var fields = m("contract", m("const", CONTRACT), "api_revision", m("const", API_REVISION),
                "status", m("enum", List.of("complete", "partial")),
                "traversal_complete", m("type", "boolean"),
                "records", m("type", "array", "items", root),
                "offset", m("type", "integer", "minimum", 0),
                "results_complete", m("type", "boolean"),
                "safe_continuation", m("type", "boolean"),
                "next_cursor", m("type", List.of("string", "null")));
        var required = new ArrayList<>(fields.keySet());
        fields.put("namespace", m("type", "string"));
        fields.put("scoring", m("type", "object"));
        fields.put("threshold", m("type", "number"));
        fields.put("stop_reason", m("type", "string"));
        fields.put("more_available", m("type", List.of("boolean", "null")));
        fields.put("coverage", m("const", "partial"));
        fields.put("thesaurus_resource", m("type", "string"));
        fields.put("parent_comparison", m("type", "object", "properties", m(
                "status", m("enum", List.of("accepted", "complete", "error")),
                "operation_id", m("type", "string"), "candidate_edges", m("type", "integer"),
                "code", m("type", "string"), "message", m("type", "string")), "required", List.of("status", "operation_id"),
                "additionalProperties", false));
        var provenance = obj(root.get("properties"));
        fields.put("provenance_updates", m("type", "array", "items", m("type", "object",
                "properties", m("source_id", provenance.get("source_id"),
                        "streams", provenance.get("streams"), "matched_root_ids", provenance.get("matched_root_ids"),
                        "antonym_substitutions", provenance.get("antonym_substitutions")),
                "required", List.of("source_id", "streams", "matched_root_ids"), "additionalProperties", false)));
        fields.put("recall_progress", m("type", "object", "properties", m(
                        "phase", m("enum", List.of("enumerating_roots", "indexing_bindings", "scoring")),
                        "projected_roots", m("type", "integer", "minimum", 0),
                        "candidate_roots", m("type", "integer", "minimum", 0),
                        "indexed_roots", m("type", "integer", "minimum", 0),
                        "completed_operands", m("type", "integer", "minimum", 0),
                        "total_operands", m("type", "integer", "minimum", 0),
                        "discovered_activations", m("type", "integer", "minimum", 0),
                        "settled_activations", m("type", "integer", "minimum", 0)),
                "required", List.of("phase"), "additionalProperties", false));
        return m("type", "object", "properties", fields, "required", required,
                "additionalProperties", false);
    }

    private static Map<String, Object> compactBindingsSchema() {
        var base = m("concept_id", m("type", "string"), "content", m("type", "string"),
                "node_type", m("enum", List.of("concept_leaf", "concept_branch")),
                "language", m("type", "string", "minLength", 1),
                "vocabulary", m("type", "array", "items", termSchema()));
        var primary = new LinkedHashMap<>(base);
        primary.put("source_body", m("const", true));
        primary.put("relation", m("enum", List.of("synonym", "antonym")));
        primary.put("synonyms", m("type", "array", "items", m("oneOf", List.of(m("type", "string"),
                m("type", "object", "properties", base, "additionalProperties", false)))));
        return m("type", "array", "minItems", 1, "items", m("oneOf", List.of(
                m("type", "null"), m("const", true), m("type", "string"),
                m("type", "object", "properties", primary, "additionalProperties", false))));
    }

    private static Map<String, Object> seedsSchema() {
        return m(
                "type",
                "array",
                "items",
                m(
                        "type",
                        "object",
                        "properties",
                        m("id", m("type", "string"), "ref", m("type", "string")),
                        "required",
                        List.of("id", "ref"),
                        "additionalProperties",
                        false));
    }

    private static Map<String, Object> termSchema() {
        return m(
                "type",
                "object",
                "properties",
                m(
                        "term",
                        m("type", "string"),
                        "relation",
                        m("type", "string", "enum", List.of("synonym", "antonym")),
                        "language",
                        m("type", "string")),
                "required",
                List.of("term", "relation"),
                "additionalProperties",
                false);
    }
}
