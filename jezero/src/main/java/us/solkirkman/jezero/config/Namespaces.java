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

package us.solkirkman.jezero.config;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.function.Supplier;

/**
 * Immutable instance configuration and the single physical-name/qualified-identity boundary. The
 * dynamic scope is confined to one synchronous operation, never an inherited thread default. Public
 * preparation code can use run() without constructing a service or accessing a graph.
 */
public final class Namespaces {
    private static final ThreadLocal<Namespaces> ACTIVE = new ThreadLocal<>();
    public final String primary;
    public final SortedSet<String> reads;
    private static final Map<String, String> ALIASES =
            Map.of(
                    "n2_namespace",
                    "contract",
                    "_n2_source_tree",
                    "source_tree",
                    "_n2_primary_binding",
                    "primary_binding",
                    "_n2_control",
                    "control",
                    "_n2_receipt",
                    "receipt",
                    "_n2_synonym_identity",
                    "synonym_identity",
                    "_n2_vocabulary_assertion",
                    "vocabulary_assertion");
    public static final Set<String> BASENAMES =
            Set.of(
                    "identity_key",
                    "write_operation", "write_effect", "write_owner", "write_phase",
                    "write_intent", "write_target", "write_payload", "write_sequence", "write_edge",
                    "writer_principal",
                    "node_id",
                    "node_type",
                    "namespace",
                    "contract",
                    "node_content",
                    "source_index",
                    "edge_id",
                    "edge_type",
                    "edge_direction",
                    "lookup_key",
                    "bulk_revision",
                    "by_node_id",
                    "by_lookup_key",
                    "by_edge_id",
                    "control",
                    "receipt",
                    "source_root",
                    "source_occurrence_metadata",
                    "source_branch",
                    "source_leaf",
                    "source_edge",
                    "concept_leaf",
                    "concept_branch",
                    "concept_edge",
                    "concept_language",
                    "concept_type",
                    "concept_role",
                    "source_root_id",
                    "semantic_review",
                    "category",
                    "composition",
                    "ordering",
                    "synonym",
                    "antonym",
                    "source_tree",
                    "primary_binding",
                    "synonym_identity",
                    "vocabulary_assertion",
                    "unit_hash",
                    "definition_hash",
                    "operation_id",
                    "concept_contract",
                    "relation_kind",
                    "assertions",
                    "root_id",
                    "source_identity",
                    "manifest_hash",
                    "hash_scheme",
                    "owner",
                    "lifecycle",
                    "source_id",
                    "concept_id",
                    "relation",
                    "pair_id",
                    "low",
                    "high",
                    "creation_owner",
                    "canonical_edge_id",
                    "out_id",
                    "in_id",
                    "edge_role",
                    "after_hash",
                    "action_id",
                    "source_receipt",
                    "edge_identity",
                    "vocabulary",
                    "vocabulary_assertions",
                    "tree_root",
                    "source_contract",
                    "target_id");

    public Namespaces(String primary, Collection<String> reads) {
        validPrefix(primary);
        this.primary = primary;
        var all = new TreeSet<String>();
        all.add(primary);
        for (String p : reads) {
            validPrefix(p);
            all.add(p);
        }
        this.reads = Collections.unmodifiableSortedSet(all);
        var mapped = new HashMap<String, String>();
        for (String p : all)
            for (String b : BASENAMES) {
                String identity = p + "\0" + b, old = mapped.put(p + b, identity);
                if (old != null && !old.equals(identity))
                    throw new IllegalArgumentException(
                            "Namespace physical-name collision: " + p + b);
            }
    }

    public static Namespaces from(Properties c) {
        String p = c.getProperty("namespace.primary-prefix");
        String r = c.getProperty("namespace.read-prefixes", "");
        return new Namespaces(p, r.isEmpty() ? List.of() : Arrays.asList(r.split(",", -1)));
    }

    public static void validPrefix(String p) {
        if (!identifier(p, 128))
            throw new IllegalArgumentException(
                    "Explicit nonempty namespace prefix must be a backend schema identifier"
                            + " (max128): "
                            + p);
    }

    public static Namespaces current() {
        var n = ACTIVE.get();
        if (n == null) throw new IllegalStateException("An explicit namespace scope is required");
        return n;
    }

    public static Namespaces active() {
        return ACTIVE.get();
    }

    public interface Scope extends AutoCloseable {
        void close();
    }

    public Scope enter() {
        var old = ACTIVE.get();
        ACTIVE.set(this);
        return () -> {
            if (old == null) ACTIVE.remove();
            else ACTIVE.set(old);
        };
    }

    public <T> T run(Supplier<T> f) {
        var old = ACTIVE.get();
        ACTIVE.set(this);
        try {
            return f.get();
        } finally {
            if (old == null) ACTIVE.remove();
            else ACTIVE.set(old);
        }
    }

    public void run(Runnable f) {
        run(
                () -> {
                    f.run();
                    return null;
                });
    }

    public static String basename(String logical) {
        if (ALIASES.containsKey(logical)) return ALIASES.get(logical);
        return logical.startsWith("_n2_")
                ? logical.substring(4)
                : logical.startsWith("n2_") ? logical.substring(3) : logical;
    }

    public static String name(String p, String logical) {
        validPrefix(p);
        String b = basename(logical);
        if (!identifier(b, 256 - p.length()))
            throw new IllegalArgumentException("Invalid physical schema identifier");
        return p + b;
    }

    private static boolean identifier(String value, int maxLength) {
        if (value == null || value.isEmpty() || value.length() > maxLength) return false;
        char first = value.charAt(0);
        if (!(first == '_' || first >= 'A' && first <= 'Z' || first >= 'a' && first <= 'z'))
            return false;
        for (int i = 1; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!(c == '_'
                    || c >= 'A' && c <= 'Z'
                    || c >= 'a' && c <= 'z'
                    || c >= '0' && c <= '9')) return false;
        }
        return true;
    }

    public String name(String logical) {
        return name(primary, logical);
    }

    public static String logical(String p, String physical) {
        if (!physical.startsWith(p)) throw new IllegalArgumentException("Foreign physical field");
        String b = physical.substring(p.length());
        String logical =
                b.equals("contract")
                        ? "n2_namespace"
                        : Set.of(
                                                "operation_id",
                                                "concept_contract",
                                                "relation_kind",
                                                "assertions",
                                                "creation_owner",
                                                "source_identity",
                                                "source_root")
                                        .contains(b)
                                ? "n2_" + b
                                : b;
        if (!name(p, logical).equals(physical))
            throw new IllegalArgumentException("Noncanonical physical field mapping");
        return logical;
    }

    public static String logicalType(String p, String physical) {
        if (!physical.startsWith(p)) throw new IllegalArgumentException("Foreign physical type");
        String b = physical.substring(p.length());
        String logical =
                Set.of(
                                        "source_tree",
                                        "primary_binding",
                                        "control",
                                        "receipt",
                                        "synonym_identity",
                                        "vocabulary_assertion",
                                        "source_receipt",
                                        "edge_identity", "write_operation", "write_effect", "semantic_review")
                                .contains(b)
                        ? "_n2_" + b
                        : b;
        if (!name(p, logical).equals(physical))
            throw new IllegalArgumentException("Noncanonical physical type mapping");
        return logical;
    }

    public Object storedValue(String key, Object value) {
        return Set.of("node_type", "edge_type", "n2_relation_kind").contains(key)
                ? name((String) value)
                : value;
    }

    public static Object logicalValue(String owner, String key, Object value) {
        if (key.equals("node_type")) return logicalType(owner, (String) value);
        if (Set.of("edge_type", "n2_relation_kind").contains(key)) {
            String s = (String) value;
            if (!s.startsWith(owner))
                throw new IllegalArgumentException("Type/role owner mismatch");
            return s.substring(owner.length());
        }
        return value;
    }

    /** Parse the fixed-length suffix, not the longest configured textual prefix. */
    public static String owner(String id) {
        if (id != null) {
            if (id.length() > 64 && lowerHexSuffix(id)) {
                String p = id.substring(0, id.length() - 64);
                if (identifier(p, 128)) return p;
            }

        }
        throw new IllegalArgumentException("Expected a complete namespace-qualified ID");
    }

    private static boolean lowerHexSuffix(String id) {
        for (int i = id.length() - 64; i < id.length(); i++) {
            char c = id.charAt(i);
            if (!(c >= '0' && c <= '9' || c >= 'a' && c <= 'f')) return false;
        }
        return true;
    }

    public static boolean hashId(String id) {
        try {
            String p = owner(id);
            return id.length() - p.length() == 64;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    public boolean readable(String id) {
        return reads.contains(owner(id));
    }

    public boolean owned(String id) {
        return primary.equals(owner(id));
    }

    public void requireOwned(String id) {
        if (!owned(id))
            throw new IllegalArgumentException("Foreign namespace mutation is forbidden");
    }

    public String schemaOwner(String physical) {
        String found = null;
        for (String p : reads)
            for (String b : BASENAMES)
                if (name(p, b).equals(physical)) {
                    if (found != null && !found.equals(p))
                        throw new IllegalArgumentException("Ambiguous physical name");
                    found = p;
                }
        if (found != null) return found;
        for (String p : reads)
            if (physical.startsWith(p)) {
                if (found != null)
                    throw new IllegalArgumentException(
                            "Unregistered overlapping physical schema mapping");
                found = p;
            }
        return found;
    }

    public void requireOwnName(String physical) {
        if (!identifier(physical, 256))
            throw new IllegalArgumentException("Invalid physical schema identifier");
        if (!primary.equals(schemaOwner(physical)))
            throw new IllegalArgumentException("DDL is restricted to primary-owned physical names");
    }

    public String control() {
        return control(primary);
    }

    public static String control(String owner) {
        return us.solkirkman.jezero.bulk.TypedIds.hashFieldsFor(owner, "n2-bulk-control-v1");
    }

    public static String digest(String p, byte[] bytes) {
        validPrefix(p);
        try {
            return p + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public String hash(String value) {
        return digest(primary, value.getBytes(StandardCharsets.UTF_8));
    }

    public String target(String backend) {
        return primary
                + "target:"
                + hash(
                        backend
                                + "\0"
                                + primary
                                + "\0n2-bulk-v6\0n2-source-sha256-v3\0n2-concept-sha256-v2");
    }

    public Map<String, Object> descriptor() {
        var out = new TreeMap<String, Object>();
        out.put("primary_prefix", primary);
        out.put("read_prefixes", reads);
        out.put("contract", "n2-bulk-v6");
        return out;
    }

    public Map<String, Object> mappings() {
        var out = new TreeMap<String, Object>();
        for (String p : reads) {
            var m = new TreeMap<String, String>();
            for (String b : BASENAMES) m.put(b, name(p, b));
            out.put(p, m);
        }
        return out;
    }
}
