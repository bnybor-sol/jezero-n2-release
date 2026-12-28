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

package us.solkirkman.jezero.jg.api;

import org.apache.tinkerpop.gremlin.process.traversal.*;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.filter.DropStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.AddPropertyStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.LambdaSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.event.MutationListener;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.decoration.*;
import org.apache.tinkerpop.gremlin.structure.*;

import us.solkirkman.jezero.bulk.Bindings;
import us.solkirkman.jezero.bulk.Bulk;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.config.Namespaces;

import java.util.*;

/** Structural raw-traversal view. No query text rewriting and no native-handle escape. */
public final class NamespaceTraversal implements MutationListener {
    private final Namespaces ns;
    private final Set<Element> touched = new HashSet<>(), removed = new HashSet<>();

    public NamespaceTraversal(Namespaces ns) {
        this.ns = ns;
    }

    private String owner(Element e) {
        String result = null;
        for (String k : e.keys())
            if (k.endsWith("namespace")) {
                Object value = e.value(k);
                String p = k.substring(0, k.length() - "namespace".length());
                if (value instanceof String && value.equals(p)) {
                    if (result != null)
                        throw new IllegalArgumentException("Conflicting namespace ownership");
                    result = p;
                }
            }
        return result;
    }

    private boolean visible(Element e) {
        String p = owner(e);
        if (p == null || !ns.reads.contains(p)) return false;
        String key = Namespaces.name(p, e instanceof Edge ? "edge_id" : "node_id");
        if (!e.property(key).isPresent() || !p.equals(Namespaces.owner(e.value(key))))
            throw new IllegalArgumentException("Qualified ID and owner disagree");
        if (!published(e, p)) return false;
        if (e instanceof Edge x) return visible(x.outVertex()) && visible(x.inVertex());
        return true;
    }

    private boolean published(Element e, String prefix) {
        var writer = e.property(Namespaces.name(prefix, "write_owner"));
        if (!writer.isPresent()) return true;
        String id = (String) writer.value();
        try (var traversal = e.graph().traversal()) {
            var state = traversal.V().has(Namespaces.name(prefix, "node_id"), id)
                    .values(Namespaces.name(prefix, "write_phase")).limit(2).toList();
            return state.equals(List.of("committed"));
        } catch (Exception error) {
            throw new IllegalStateException("Could not verify managed ownership", error);
        }
    }

    public SubgraphStrategy view() {
        return SubgraphStrategy.build()
                .vertices(__.<Vertex>filter(t -> visible(t.get())))
                .edges(__.<Edge>filter(t -> visible(t.get())))
                .checkAdjacentVertices(true)
                .create();
    }

    public EventStrategy events() {
        return EventStrategy.build()
                .detach(EventStrategy.Detachment.NONE)
                .addListener(this)
                .create();
    }

    private void owned(Element e) {
        if (!ns.primary.equals(owner(e)))
            throw new IllegalArgumentException("Foreign namespace mutation rejected");
        if (!published(e, ns.primary))
            throw new IllegalArgumentException("Provisional or retired managed effects are immutable");
        if (e instanceof Vertex && e.property(ns.name("node_type")).isPresent()) {
            String type = e.value(ns.name("node_type"));
            for (String reserved :
                    List.of(
                            "control",
                            "receipt",
                            "source_tree",
                            "primary_binding",
                            "synonym_identity",
                            "vocabulary_assertion",
                            "source_receipt",
                            "edge_identity", "write_operation", "write_effect"))
                if (type.equals(ns.name(reserved)))
                    throw new IllegalArgumentException(
                            "Managed internal records are private to structured operations");
        }
    }

    private void change(Element e) {
        owned(e);
        touched.add(e);
    }

    private void beforeDrop(Object value) {
        if (value instanceof Property<?> p && immutable(p.key()))
            throw new IllegalArgumentException("Raw identity fields are immutable");
        Element e = value instanceof Property<?> p ? p.element() : (Element) value;
        if (e instanceof VertexProperty<?> p) e = p.element();
        owned(e);
        if (e instanceof Vertex v) {
            var it = v.edges(Direction.BOTH);
            while (it.hasNext()) owned(it.next());
        }
    }

    public TraversalStrategy<?> guard() {
        return new MutationGuard(this);
    }

    private static final class MutationGuard
            extends AbstractTraversalStrategy<TraversalStrategy.FinalizationStrategy>
            implements TraversalStrategy.FinalizationStrategy {
        private final NamespaceTraversal policy;

        MutationGuard(NamespaceTraversal p) {
            policy = p;
        }

        public void apply(Traversal.Admin<?, ?> t) {
            for (var s : new ArrayList<>(t.getSteps()))
                if (s instanceof DropStep<?>)
                    t.addStep(
                            t.getSteps().indexOf(s),
                            new LambdaSideEffectStep<>(t, x -> policy.beforeDrop(x.get())));
                else if (s instanceof AddPropertyStep<?>)
                    t.addStep(
                            t.getSteps().indexOf(s),
                            new LambdaSideEffectStep<>(
                                    t,
                                    x -> {
                                        if (!(x.get() instanceof Vertex || x.get() instanceof Edge))
                                            throw new IllegalArgumentException(
                                                    "Raw meta-properties cannot be safely scoped");
                                        policy.owned((Element) x.get());
                                    }));
        }
    }

    public void verify() {
        for (var e : touched)
            if (!removed.contains(e)) {
                owned(e);
                if (!visible(e))
                    throw new IllegalArgumentException("New record is outside the configured view");
                for (String k : e.keys()) ns.requireOwnName(k);
                ns.requireOwnName(e.label());
                if (e instanceof Vertex v) ns.requireOwnName(v.value(ns.name("node_type")));
            }
    }

    private boolean immutable(String key) {
        return List.of("identity_key", "namespace", "node_id", "node_type", "edge_id", "edge_type",
                "write_owner", "write_phase", "write_intent", "write_target", "write_payload",
                "write_sequence", "write_edge")
                .stream().map(ns::name).anyMatch(key::equals);
    }

    private String identityKey(Element element) {
        var p = element.property(ns.name("identity_key"));
        if (p.isPresent() && p.value() instanceof String id && !id.isBlank()) return id;
        throw new IllegalArgumentException("Missing immutable raw creation key");
    }

    public void vertexAdded(Vertex v) {
        ns.requireOwnName(v.label());
        String id = TypedIds.rawVertex(ns.primary, Namespaces.logicalType(ns.primary, v.label()),
                identityKey(v));
        try (var traversal = v.graph().traversal()) {
            if (traversal.V().has(ns.name("node_id"), id).hasNext())
                throw new IllegalArgumentException("Raw vertex identity already exists");
        } catch (Exception e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
        v.property(ns.name("namespace"), ns.primary);
        v.property(ns.name("node_id"), id);
        v.property(ns.name("node_type"), v.label());
        touched.add(v);
    }

    private String endpoint(Vertex v) {
        return v.value(Namespaces.name(owner(v), "node_id"));
    }

    private String nodeType(Vertex v) {
        String prefix = owner(v), key = Namespaces.name(prefix, "node_type");
        return Namespaces.logicalType(prefix, v.value(key));
    }

    public void edgeAdded(Edge e) {
        ns.requireOwnName(e.label());
        var out = e.outVertex();
        var in = e.inVertex();
        if (!visible(out) || !visible(in))
            throw new IllegalArgumentException("Excluded edge endpoint");
        String outId = endpoint(out), inId = endpoint(in);
        String outType = nodeType(out), inType = nodeType(in);
        String role = Namespaces.logicalType(ns.primary, e.label());
        String key = identityKey(e);
        String id;
        if ("synonym".equals(role)
                && outType.startsWith("concept_") && inType.startsWith("concept_")
                && !outType.equals("concept_edge") && !inType.equals("concept_edge")) {
            if (outId.equals(inId)) throw new IllegalArgumentException("A synonym needs distinct endpoints");
            id = ns.run(() -> Bindings.pair(outId, inId));
            e.property(ns.name("relation_kind"), ns.name("concept_synonym"));
        } else if (Bulk.LEXICAL.contains(role)
                && Set.of("source_root", "source_branch", "source_leaf").contains(outType)
                && Set.of("concept_leaf", "concept_branch").contains(inType)) {
            ns.requireOwned(outId);
            id = Bindings.primaryEdge(outId, inId, role);
            e.property(ns.name("relation_kind"), ns.name("primary_binding"));
        } else {
            id = TypedIds.rawEdge(ns.primary, role, outId, inId, key);
        }
        try (var traversal = e.graph().traversal()) {
            if (traversal.E().has(ns.name("edge_id"), id).hasNext())
                throw new IllegalArgumentException("Raw edge identity already exists");
        } catch (Exception failure) {
            throw new IllegalArgumentException(failure.getMessage(), failure);
        }
        e.property(ns.name("namespace"), ns.primary);
        e.property(ns.name("edge_id"), id);
        e.property(ns.name("edge_type"), e.label());
        touched.add(e);
    }

    public void vertexRemoved(Vertex v) {
        owned(v);
        removed.add(v);
    }

    public void edgeRemoved(Edge e) {
        owned(e);
        removed.add(e);
    }

    public void vertexPropertyChanged(Vertex v, VertexProperty p, Object x, Object... kv) {
        change(v);
    }

    public void vertexPropertyRemoved(VertexProperty p) {
        change(p.element());
    }

    public void edgePropertyChanged(Edge e, Property p, Object x) {
        change(e);
    }

    public void edgePropertyRemoved(Edge e, Property p) {
        change(e);
    }

    public void vertexPropertyPropertyChanged(VertexProperty p, Property old, Object x) {
        throw new IllegalArgumentException("Meta-properties are not namespace-scopable");
    }

    public void vertexPropertyPropertyRemoved(VertexProperty p, Property old) {
        throw new IllegalArgumentException("Meta-properties are not namespace-scopable");
    }
}
