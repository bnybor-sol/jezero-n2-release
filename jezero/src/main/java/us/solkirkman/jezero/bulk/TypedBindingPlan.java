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

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;

import java.util.*;

/** One primary concept per source, with explicit symmetric concept synonym assertions. */
final class TypedBindingPlan {
    private static final int INDEPENDENT_BINDINGS_PER_UNIT = 8;
    private final BulkGraph.Reader reader;
    private final String operation, operationScope;
    private final String writerPrincipal;
    private final long deadline;
    private final Map<String, Map<String, Object>> definitions = new LinkedHashMap<>(),
            desired = new LinkedHashMap<>(),
            originals = new LinkedHashMap<>(),
            baseEdges = new LinkedHashMap<>(),
            desiredEdges = new LinkedHashMap<>(),
            guards = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> foreignAssertions = new HashMap<>(),
            foreignBefore = new HashMap<>();
    private final Map<String, String> languages = new HashMap<>();
    private String requestLanguage;
    private String conceptContract;
    private final Set<String> fresh = new HashSet<>(), used = new HashSet<>();

    private TypedBindingPlan(BulkGraph.Reader r, String op, String operationScope,
                             long deadline, String writerPrincipal) {
        reader = r;
        operation = op;
        this.operationScope = operationScope;
        this.deadline = deadline;
        this.writerPrincipal = writerPrincipal;
    }

    private Map<String, Object> register(String id) {
        if (desired.containsKey(id)) return desired.get(id);
        var actual = require(reader, id, "concept_leaf", "concept_branch");
        TypedConcepts.validateMetadata(actual);
        if (hasChildren(reader, actual))
            fail("WRONG_TYPE", "Concept leaf has composition children");
        originals.put(id, actual);
        var result = new LinkedHashMap<>(actual);
        desired.put(id, result);
        return result;
    }

    private void expression(String id, String language) {
        var n = desired.get(id);
        if (!Namespaces.current().owned(id)) {
            String aid = SourceIds.internal("n2-vocabulary-assertion-v1", id);
            var old = reader.node(aid);
            if (old != null
                    && (!"_n2_vocabulary_assertion".equals(type(old))
                            || !id.equals(old.get("target_id"))))
                fail("CONFLICT", "Assertion identity occupied");
            var start =
                    foreignAssertions.getOrDefault(
                            id,
                            old == null
                                    ? m(
                                            "node_id",
                                            aid,
                                            "node_type",
                                            "_n2_vocabulary_assertion",
                                            "node_content",
                                            text(n, "node_content"),
                                            "target_id",
                                            id)
                                    : old);
            if (old != null) foreignBefore.put(id, old);
            var term =
                    m("term", text(n, "node_content"), "relation", "synonym", "language", language);
            foreignAssertions.put(
                    id, TypedConcepts.withAssertions(start, vocabulary(List.of(term)), operation));
            return;
        }
        var term = m("term", text(n, "node_content"), "relation", "synonym", "language", language);
        desired.put(id, TypedConcepts.withAssertions(n, vocabulary(List.of(term)), operation));
    }

    private record Selection(String id, String language) {}
    private record Definition(String ref, String type, String body, String language, String id,
                              Map<String, Object> input) {}

    private Selection resolve(Map<String, Object> ref, String inheritedLanguage) {
        fields(ref, "concept_id", "new_ref", "relation", "language");
        if (ref.containsKey("concept_id") == ref.containsKey("new_ref"))
            fail("INVALID_REQUEST", "Select exactly one concept_id or new_ref");
        String id, language;
        if (ref.containsKey("new_ref")) {
            String alias = text(ref, "new_ref");
            var n = definitions.get(alias);
            if (n == null) fail("INVALID_REQUEST", "Unknown concept alias");
            id = nodeId(n);
            language = languages.get(alias);
            used.add(alias);
        } else {
            id = sourceId(ref, "concept_id");
            register(id);
            language = inheritedLanguage;
        }
        if (ref.containsKey("language")) {
            if (!(ref.get("language") instanceof String))
                fail("INVALID_REQUEST", "language must be a string");
            language = (String) ref.get("language");
        }
        var concept = desired.get(id);
        if (language == null || language.isEmpty()) language = text(concept, "concept_language");
        language = TypedIds.conceptLanguage(language);
        if (!language.equals(concept.get("concept_language")))
            fail("CONCEPT_LANGUAGE_MISMATCH", "The selection language differs from the concept language");
        expression(id, language);
        return new Selection(id, normalize(language));
    }

    private Map<String, Object> primaryEdge(String source, String target, String role, boolean inspectExisting) {
        String id = Bindings.primaryEdge(source, target, role);
        var existing = inspectExisting ? reader.edge(id) : null;
        if (existing != null) {
            if (!source.equals(existing.get("out")) || !target.equals(existing.get("in"))
                    || !role.equals(existing.get("label"))
                    || !role.equals(obj(existing.get("properties")).get("edge_type")))
                fail("PRIMARY_BINDING_CONFLICT", "Canonical binding edge address is occupied");
            var result = new LinkedHashMap<>(existing);
            result.put("_existing", true);
            return result;
        }
        return m("id", id, "out", source, "in", target, "label", role, "properties",
                m("edge_type", role, "n2_relation_kind", "primary_binding", "n2_operation_id", operation));
    }

    private String ensureSynonym(String anchor, String member, Set<String> edgeIds, Set<String> guardIds,
                                 List<String> evidence, String sourceRoot) {
        if (anchor.equals(member)) return null;
        String pair = Bindings.pair(anchor, member),
                low = anchor.compareTo(member) < 0 ? anchor : member,
                high = anchor.compareTo(member) < 0 ? member : anchor;
        Map<String, Object> base = baseEdges.get(pair);
        if (base == null) {
            var matches = new ArrayList<Map<String, Object>>();
            for (var e : reader.localSynonymPair(low, high))
                if ("synonym".equals(obj(e.get("properties")).get("edge_type"))
                        && !Boolean.TRUE.equals(obj(e.get("properties")).get("historical"))) matches.add(e);
            if (matches.size() > 1)
                fail("INTEGRITY", "Duplicate forward/reverse concept synonym edges");
            base =
                    matches.isEmpty()
                            ? m(
                                    "id",
                                    pair,
                                    "out",
                                    low,
                                    "in",
                                    high,
                                    "label",
                                    "synonym",
                                    "properties",
                                    m(
                                            "edge_type",
                                            "synonym",
                                            "n2_relation_kind",
                                            "concept_synonym",
                                            "n2_operation_id",
                                            operation))
                            : new LinkedHashMap<>(matches.getFirst());
            if (!pair.equals(base.get("id")) || (matches.isEmpty() && reader.edge(pair) != null))
                fail("CONFLICT", "Canonical synonym edge ID is occupied");
            baseEdges.put(pair, base);
            if (!matches.isEmpty()) {
                reader.use(text(base, "id"));
                base.put("_existing", true);
            }
            desiredEdges.put(text(base, "id"), edgeImage(base));
        }
        String id = text(base, "id");
        desiredEdges.put(
                id,
                Bindings.asserted(
                        desiredEdges.get(id), operation, operationScope, anchor, member, "concept_synonym", null,
                        evidence, writerPrincipal, sourceRoot));
        edgeIds.add(id);
        var claim = Bindings.pairWitness(pair, low, high);
        var old = reader.node(nodeId(claim));
        if (old != null && !hash(old).equals(hash(claim)))
            fail("CONFLICT", "Synonym pair identity is occupied");
        guards.put(nodeId(claim), claim);
        guardIds.add(nodeId(claim));
        return id;
    }

    static Map<String, Object> synonym(BulkGraph.Reader reader, Map<String, Object> request,
                                       String scope, long deadline, String writerPrincipal) {
        fields(request, "operation_id", "endpoints", "evidence");
        String operation = text(request, "operation_id");
        var ids = list(request.get("endpoints"));
        if (ids.size() != 2) fail("INVALID_REQUEST", "Select two distinct concept IDs");
        String anchor = sourceId(m("id", ids.getFirst()), "id");
        String member = sourceId(m("id", ids.getLast()), "id");
        if (anchor.equals(member)) fail("INVALID_REQUEST", "Select two distinct concept IDs");
        var plan = new TypedBindingPlan(reader, operation, scope, deadline, writerPrincipal);
        var observed = new ArrayList<Map<String, Object>>();
        for (String id : List.of(anchor, member)) {
            var node = plan.register(id);
            TypedIds.verifyConcept(node);
            observed.add(m("id", id, "hash", hash(node)));
        }
        var evidence = new TreeSet<String>();
        for (Object ref : list(request.get("evidence"))) {
            deadline(deadline);
            String id = sourceId(m("id", ref), "id");
            if (!evidence.add(id)) continue;
            var root = require(reader, id, "source_root");
            SourceLifecycle.published(reader, root);
            var marker = reader.node(SourceIds.marker(id));
            observed.add(m("id", nodeId(marker), "hash", hash(marker)));
        }
        if (evidence.isEmpty()) fail("INVALID_REQUEST", "Supply published evidence roots");
        var guards = new HashSet<String>();
        String id = plan.ensureSynonym(anchor, member, new HashSet<>(), guards, new ArrayList<>(evidence), null);
        var nodes = new ArrayList<Map<String, Object>>();
        for (String guard : guards) {
            var old = reader.node(guard);
            if (old == null) nodes.add(plan.guards.get(guard));
            else observed.add(m("id", guard, "hash", hash(old)));
        }
        var before = plan.baseEdges.get(id);
        var after = plan.desiredEdges.get(id);
        boolean existing = Boolean.TRUE.equals(before.get("_existing"));
        if (!existing) WriteProvenance.stamp(obj(after.get("properties")), writerPrincipal);
        var unit = unit(TypedIds.hashFields("n2-concept-synonym-receipt-v1", scope), nodes,
                List.of(existing ? before : after), observed);
        unit.put("concept_contract", TypedIds.CONCEPT);
        if (existing && !hash(edgeImage(before)).equals(hash(after))) {
            unit.put("edge_updates", List.of(m("id", id, "before_hash", hash(edgeImage(before)), "after", after,
                    "set", m("n2_assertions", obj(after.get("properties")).get("n2_assertions")))));
        }
        unit.remove("hash");
        unit.put("hash", hash(unit));
        return unit;
    }

    static Map<String, Object> prepare(
            BulkGraph.Reader reader, Map<String, Object> request, String scope, long deadline) {
        return prepare(reader, request, scope, deadline, null);
    }

    static Map<String, Object> prepare(
            BulkGraph.Reader reader, Map<String, Object> request, String scope, long deadline, String writerPrincipal) {
        return prepare(reader, request, scope, deadline, writerPrincipal, Set.of());
    }

    static Map<String, Object> prepare(BulkGraph.Reader reader, Map<String, Object> request,
            String scope, long deadline, String writerPrincipal, Set<String> acknowledgedSources) {
        return prepare(reader, request, scope, deadline, writerPrincipal, acknowledgedSources, false);
    }

    static Map<String, Object> prepare(BulkGraph.Reader reader, Map<String, Object> request,
            String scope, long deadline, String writerPrincipal, Set<String> acknowledgedSources,
            boolean initialNestedBinding) {
        return new TypedBindingPlan(reader, text(request, "operation_id"), scope, deadline, writerPrincipal)
                .build(request, acknowledgedSources, initialNestedBinding);
    }

    private Map<String, Object> build(Map<String, Object> request, Set<String> acknowledgedSources,
                                      boolean initialNestedBinding) {
        fields(request, "operation_id", "concept_contract", "new_concepts", "assignments", "source_root_id",
                "language", "compact");
        requestLanguage = LexicalLanguage.choose(request, null);
        String expectedRoot = request.containsKey("source_root_id") ? sourceId(request, "source_root_id") : null;
        if (!TypedIds.supportsConceptContract(request.get("concept_contract")))
            fail("UNSUPPORTED_CONTRACT", "Unknown concept contract");
        conceptContract = text(request, "concept_contract");
        var preparedDefinitions = new ArrayList<Definition>();
        var definitionRefs = new HashSet<String>();
        for (var d : objects(request.getOrDefault("new_concepts", List.of()))) {
            deadline(deadline);
            fields(d, "ref", "node_type", "content", "vocabulary", "language");
            String ref = text(d, "ref"),
                    type = (String) d.getOrDefault("node_type", "concept_leaf"),
                    body = TypedIds.storedConceptBody(text(d, "content"));
            if (!definitionRefs.add(ref)) fail("INVALID_REQUEST", "Duplicate concept alias");
            String language = LexicalLanguage.choose(d, requestLanguage);
            language = TypedIds.conceptLanguage(language == null ? "und" : language);
            String id = TypedIds.concept(type, language, body);
            preparedDefinitions.add(new Definition(ref, type, body, language, id, d));
        }
        reader.prefetch(preparedDefinitions.stream().map(Definition::id).distinct().toList(), List.of(), List.of());
        for (var definition : preparedDefinitions) {
            deadline(deadline);
            String ref = definition.ref(), type = definition.type(), body = definition.body(),
                    language = definition.language(), id = definition.id();
            languages.put(ref, language);
            if (!desired.containsKey(id)) {
                var actual = TypedIds.lookup(reader, type, language, body);
                if (actual == null) {
                    var n = node(id, type, body, operation);
                    n.put("n2_namespace", conceptContract);
                    n.put("n2_concept_contract", conceptContract);
                    n.put("concept_language", language);
                    desired.put(id, n);
                    fresh.add(id);
                } else register(id);
            }
            desired.put(
                    id,
                    TypedConcepts.withAssertions(
                            desired.get(id),
                            vocabulary(LexicalLanguage.inheritVocabulary(definition.input().getOrDefault("vocabulary", List.of()),
                                    requestLanguage == null ? null : language)),
                            operation));
            expression(id, language);
            definitions.put(ref, m("node_id", id));
        }
        var assignments = objects(request.get("assignments"));
        if (assignments.isEmpty()) fail("INVALID_REQUEST", "At least one assignment is required");
        // Binding verification reads the source paths and primary reservations repeatedly.
        // Remote readers can hydrate those records together within this read's revision fence.
        var sourceIds = assignments.stream().map(a -> sourceId(a, "source_id")).distinct().toList();
        sourceIds.forEach(Namespaces.current()::requireOwned);
        if (initialNestedBinding && acknowledgedSources.containsAll(sourceIds)) {
            // The first plan follows the constructed tree. Submission checks each
            // primary reservation, and a collision replans against live bindings.
            reader.prefetch(sourceIds, List.of(), List.of());
        } else {
            var addresses = new ArrayList<>(sourceIds);
            sourceIds.forEach(id -> addresses.add(Bindings.primaryMarker(id)));
            reader.prefetch(addresses, List.of(), List.of());
            var incidence = reader.prefetchIncidence(sourceIds);
            if (acknowledgedSources.isEmpty()) {
                var links = incidence.nodes().stream().filter(id -> {
                    var node = reader.node(id);
                    return node != null && "source_edge".equals(type(node));
                }).toList();
                reader.prefetchIncidence(links);
            }
        }
        var refs = new HashSet<String>();
        var sources = new HashSet<String>();
        var newPrimaryMarkers = new HashSet<String>();
        var groups = new ArrayList<Map<String, Object>>();
        for (var a : assignments) {
            deadline(deadline);
            fields(a, "ref", "source_id", "expected_hash", "selections", "synonyms");
            String ref = text(a, "ref"), source = sourceId(a, "source_id");
            if (!refs.add(ref) || !sources.add(source))
                fail("INVALID_REQUEST", "Duplicate assignment or source");
            Namespaces.current().requireOwned(source);
            var sourceNode = require(reader, source, "source_root", "source_branch", "source_leaf");
            SourceLifecycle.published(reader, sourceNode);
            if (acknowledgedSources.contains(source)) {
                if (!expectedRoot.equals(SourceLifecycle.root(reader, sourceNode)))
                    fail("SOURCE_ROOT_MISMATCH", "Acknowledged source belongs to a different root");
            } else {
                var path = BulkTopology.sourcePath(reader, source);
                if (expectedRoot != null && !expectedRoot.equals(
                        text(objects(path.getFirst().get("nodes")).getLast(), "id")))
                    fail("SOURCE_ROOT_MISMATCH", "Assignment does not belong to the selected source root");
                if (hasChildren(reader, sourceNode)) fail("WRONG_TYPE", "Malformed source leaf");
            }
            if (a.containsKey("expected_hash") && !hash(sourceNode).equals(a.get("expected_hash")))
                fail("CONFLICT", "Source observation changed");
            var selections = objects(a.get("selections"));
            if (selections.size() != 1)
                fail(
                        "INVALID_REQUEST",
                        "Each source assignment requires exactly one primary concept");
            var selected = selections.getFirst();
            String relation = text(selected, "relation");
            if (!LEXICAL.contains(relation)) fail("INVALID_REQUEST", "Unknown binding polarity");
            var selection = resolve(selected, requestLanguage);
            String target = selection.id();
            boolean inspectPrimary = !initialNestedBinding || !acknowledgedSources.contains(source);
            var primary = inspectPrimary ? Bindings.primary(reader, source, true) : m();
            if (primary.get("concept_id") != null
                    && (!target.equals(primary.get("concept_id"))
                            || !relation.equals(primary.get("relation"))))
                fail("PRIMARY_BINDING_CONFLICT", "Source already has a different primary concept");
            var touched = new LinkedHashSet<String>();
            touched.add(target);
            var edgeIds = new LinkedHashSet<String>();
            var guardIds = new LinkedHashSet<String>();
            var records = new ArrayList<Map<String, Object>>();
            var checks = new LinkedHashSet<String>();
            checks.add(source);
            var marker =
                    m(
                            "node_id",
                            Bindings.primaryMarker(source),
                            "node_type",
                            "_n2_primary_binding",
                            "source_id",
                            source,
                            "concept_id",
                            target,
                            "relation",
                            relation);
            if (primary.get("marker") != null && !hash(primary.get("marker")).equals(hash(marker)))
                fail("PRIMARY_BINDING_CONFLICT", "Primary reservation is incompatible");
            guards.put(nodeId(marker), marker);
            guardIds.add(nodeId(marker));
            if (!inspectPrimary) newPrimaryMarkers.add(nodeId(marker));
            var observed = objects(primary.getOrDefault("edges", List.of()));
            var binding = primaryEdge(source, target, relation, inspectPrimary);
            if (!observed.isEmpty() && !binding.get("id").equals(observed.getFirst().get("id")))
                fail("PRIMARY_BINDING_CONFLICT", "Existing binding has a different identity");
            String bid = text(binding, "id");
            baseEdges.put(bid, binding);
            desiredEdges.put(
                    bid,
                    Bindings.asserted(
                            edgeImage(binding), operation, operationScope, source, target, "primary_binding",
                            selection.language()));
            edgeIds.add(bid);
            var members = new TreeSet<String>();
            for (var synonym : objects(a.getOrDefault("synonyms", List.of()))) {
                fields(synonym, "concept_id", "new_ref", "language");
                String member = resolve(synonym, null).id();
                touched.add(member);
                if (member.equals(target) || !members.add(member)) continue;
                String eid = ensureSynonym(target, member, edgeIds, guardIds, List.of(),
                        SourceLifecycle.root(reader, sourceNode));
                if (eid != null)
                    records.add(
                            m(
                                    "record_type",
                                    "synonym",
                                    "assignment_ref",
                                    ref,
                                    "concept_id",
                                    target,
                                    "synonym_id",
                                    member,
                                    "edge_id",
                                    eid));
            }
            records.addFirst(
                    m(
                            "record_type",
                            "binding",
                            "assignment_ref",
                            ref,
                            "source_id",
                            source,
                            "source_type",
                            type(sourceNode),
                            "concept_id",
                            target,
                            "concept_type",
                            type(desired.get(target)),
                            "relation",
                            relation,
                            "edge_id",
                            bid,
                            "new_ref",
                            selected.get("new_ref"),
                            "primary",
                            true,
                            "synonyms_supplied",
                            a.containsKey("synonyms"),
                            "synonym_ids",
                            new ArrayList<>(members)));
            groups.add(
                    m(
                            "concepts",
                            touched,
                            "edge_ids",
                            edgeIds,
                            "guard_ids",
                            guardIds,
                            "checks",
                            checks,
                            "records",
                            records,
                            "primary_checks",
                            new ArrayList<>(
                                    List.of(
                                            m(
                                                    "source_id",
                                                    source,
                                                    "concept_id",
                                                    target,
                                                    "relation",
                                                    relation)))));
        }
        var usedIds = new HashSet<String>();
        for (String alias : used) usedIds.add(nodeId(definitions.get(alias)));
        var declared = new HashSet<>(definitions.values().stream().map(Bulk::nodeId).toList());
        if (!usedIds.equals(declared)) fail("INVALID_REQUEST", "Unused concept definition");
        boolean merge = true;
        while (merge) {
            merge = false;
            outer:
            for (int i = 0; i < groups.size(); i++)
                for (int j = i + 1; j < groups.size(); j++) {
                    var x = groups.get(i);
                    var y = groups.get(j);
                    if (Collections.disjoint(
                            (Set<?>) x.get("concepts"), (Set<?>) y.get("concepts"))) continue;
                    for (String key : List.of("concepts", "edge_ids", "guard_ids", "checks"))
                        ((Set<Object>) x.get(key)).addAll((Set<Object>) y.get(key));
                    for (String key : List.of("records", "primary_checks"))
                        ((List<Object>) x.get(key)).addAll((List<Object>) y.get(key));
                    groups.remove(j);
                    merge = true;
                    break outer;
                }
        }
        // Independent primary assignments do not need separate native transactions. Packing
        // them strengthens atomicity while avoiding one revision advance, receipt and fsync per
        // source node. Dependency-connected groups above remain indivisible, and the normal
        // atomic-byte preflight still rejects an oversized packed unit before mutation.
        var packed = new ArrayList<Map<String, Object>>();
        Map<String, Object> current = null;
        int currentBindings = 0;
        for (var group : groups) {
            int bindings = list(group.get("primary_checks")).size();
            if (current == null
                    || currentBindings + bindings > INDEPENDENT_BINDINGS_PER_UNIT) {
                current = group;
                packed.add(current);
                currentBindings = bindings;
                continue;
            }
            for (String key : List.of("concepts", "edge_ids", "guard_ids", "checks"))
                ((Set<Object>) current.get(key)).addAll((Set<Object>) group.get(key));
            for (String key : List.of("records", "primary_checks"))
                ((List<Object>) current.get(key)).addAll((List<Object>) group.get(key));
            currentBindings += bindings;
        }
        groups = packed;
        var units = new ArrayList<Map<String, Object>>();
        for (var group : groups) {
            var ids = (Set<String>) group.get("concepts");
            var nodes = new ArrayList<Map<String, Object>>();
            for (String id : ids) {
                if (fresh.contains(id)) {
                    var node = desired.get(id);
                    WriteProvenance.stamp(node, writerPrincipal);
                    nodes.add(node);
                }
            }
            var checkIds = (Set<String>) group.get("checks");
            for (Object gid : (Set<?>) group.get("guard_ids")) {
                String id = (String) gid;
                var actual = newPrimaryMarkers.contains(id) ? null : reader.node(id);
                if (actual == null) nodes.add(guards.get(id));
                else checkIds.add(id);
            }
            var edges = new ArrayList<Map<String, Object>>();
            var edgeUpdates = new ArrayList<Map<String, Object>>();
            for (Object value : (Set<?>) group.get("edge_ids")) {
                String id = (String) value;
                var after = desiredEdges.get(id);
                var before =
                        baseEdges.values().stream()
                                .filter(e -> id.equals(e.get("id")))
                                .findFirst()
                                .orElseThrow();
                if (Boolean.TRUE.equals(before.get("_existing"))) {
                    var old = edgeImage(before);
                    edges.add(before);
                    if (!hash(old).equals(hash(after)))
                        edgeUpdates.add(
                                m(
                                        "id",
                                        id,
                                        "before_hash",
                                        hash(old),
                                        "set",
                                        m(
                                                "n2_relation_kind",
                                                obj(after.get("properties"))
                                                        .get("n2_relation_kind"),
                                                "n2_assertions",
                                                obj(after.get("properties")).get("n2_assertions")),
                                        "after",
                                        after));
                } else {
                    WriteProvenance.stamp(obj(after.get("properties")), writerPrincipal);
                    edges.add(after);
                }
            }
            var updates = new ArrayList<Map<String, Object>>();
            for (String id : ids)
                if (Namespaces.current().owned(id)
                        && originals.containsKey(id)
                        && !hash(originals.get(id)).equals(hash(desired.get(id)))) {
                    var before = originals.get(id);
                    var after = desired.get(id);
                    var set = new LinkedHashMap<String, Object>();
                    for (var e : after.entrySet())
                        if (!Objects.equals(before.get(e.getKey()), e.getValue()))
                            set.put(e.getKey(), e.getValue());
                    updates.add(
                            m("id", id, "before_hash", hash(before), "set", set, "after", after));
                }
            for (String target : ids)
                if (foreignAssertions.containsKey(target)) {
                    var after = foreignAssertions.get(target);
                    var before = foreignBefore.get(target);
                    if (before == null) nodes.add(after);
                    else if (!hash(before).equals(hash(after))) {
                        var set = new LinkedHashMap<String, Object>();
                        after.forEach(
                                (k, v) -> {
                                    if (!Objects.equals(before.get(k), v)) set.put(k, v);
                                });
                        updates.add(
                                m(
                                        "id",
                                        nodeId(after),
                                        "before_hash",
                                        hash(before),
                                        "set",
                                        set,
                                        "after",
                                        after));
                    }
                }
            var unitSources = objects(group.get("primary_checks")).stream()
                    .map(check -> text(check, "source_id")).toList();
            var unit = unit(Bindings.unitReceipt(operationScope, unitSources),
                    nodes, edges, checks(reader, checkIds));
            unit.put("concept_contract", conceptContract);
            unit.put("updates", updates);
            unit.put("edge_updates", edgeUpdates);
            unit.put(
                    "concept_checks",
                    ids.stream()
                            .filter(originals::containsKey)
                            .map(
                                    id ->
                                            m(
                                                    "id",
                                                    id,
                                                    "node_type",
                                                    type(desired.get(id)),
                                                    "node_content",
                                                    desired.get(id).get("node_content")))
                            .toList());
            unit.put("primary_checks", group.get("primary_checks"));
            var records = new ArrayList<>(objects(group.get("records")));
            for (var alias : definitions.entrySet())
                if (ids.contains(nodeId(alias.getValue()))) {
                    var n = desired.get(nodeId(alias.getValue()));
                    var mapping = m(
                                    "record_type",
                                    "concept_mapping",
                                    "new_ref",
                                    alias.getKey(),
                                    "concept_id",
                                    nodeId(n),
                                    "node_type",
                                    type(n),
                                    "content",
                                    n.get("node_content"),
                                    "concept_contract",
                                    conceptContract,
                                    "fingerprint",
                                    hash(n));
                    mapping.put("concept_language", n.get("concept_language"));
                    records.add(mapping);
                }
            unit.put("result_records", records);
            unit.remove("hash");
            unit.put("hash", hash(unit));
            units.add(unit);
        }
        return m(
                "concept_contract",
                conceptContract,
                "units",
                units,
                "records",
                List.of(),
                "leaves",
                List.of(),
                "submitted_assignments",
                assignments.size());
    }
}
