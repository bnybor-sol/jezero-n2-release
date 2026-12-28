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

package us.solkirkman.jezero.query;

import org.antlr.v4.runtime.ParserRuleContext;
import org.apache.commons.text.StringEscapeUtils;
import org.antlr.v4.runtime.tree.ParseTree;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParser;

import us.solkirkman.jezero.bulk.Bulk;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.util.*;

/**
 * Structural lowering of parsed element-producing steps for a remote traversal engine. Caller
 * literals remain physical names and are never prefix-substituted.
 */
public final class NamespaceGremlin {
    private NamespaceGremlin() {}

    private static String union(Namespaces ns) {
        return String.join(
                ",",
                ns.reads.stream()
                        .map(
                                p ->
                                        "__.has("
                                                + Json.string(Namespaces.name(p, "namespace"))
                                                + ","
                                                + Json.string(p)
                                                + ")")
                        .toList());
    }

    public static String vertexFilter(Namespaces ns) {
        return ".or(" + union(ns) + ")";
    }

    public static String edgeFilter(Namespaces ns) {
        return vertexFilter(ns)
                + ".filter(__.outV()"
                + vertexFilter(ns)
                + ").filter(__.inV()"
                + vertexFilter(ns)
                + ")";
    }

    private static final String MUTATION =
            "(?:traversalMethod|traversalSourceSpawnMethod)_(?:property|addV|addE)";

    private static final Set<String> RESERVED_VERTICES =
            Set.of("source_root", "source_branch", "source_leaf", "source_edge",
                    "concept_leaf", "concept_branch", "source_occurrence_metadata");

    public static void validateMutationNames(String query, Namespaces ns) {
        creations(query, SafeGremlin.parse(query), ns);
    }

    private static Map<Integer, String> creations(
            String query, GremlinParser.QueryListContext tree, Namespaces ns) {
        var calls = new ArrayList<ParserRuleContext>();
        collectCalls(tree, calls);
        calls.sort(Comparator.comparingInt(c -> c.getStart().getStartIndex()));
        var creationKeys = new HashMap<Integer, String>();
        var keySetters = new HashSet<Integer>();
        for (int i = 0; i < calls.size(); i++) {
            var call = calls.get(i);
            String name = literal(call.getText());
            ns.requireOwnName(name);
            String kind = GremlinParser.ruleNames[call.getRuleIndex()];
            int start = charOffset(query, call.getStart().getStartIndex());
            if (kind.endsWith("_property")) {
                if (Set.of(ns.name("namespace"), ns.name("node_id"), ns.name("node_type"),
                        ns.name("edge_id"), ns.name("edge_type"), ns.name("write_owner"),
                        ns.name("write_phase"), ns.name("write_intent"), ns.name("write_target"),
                        ns.name("write_payload"), ns.name("write_sequence"), ns.name("write_edge")).contains(name)
                        || (name.equals(ns.name("identity_key")) && !keySetters.contains(start)))
                    throw new IllegalArgumentException("Raw identity fields are immutable");
                continue;
            }

            if (kind.endsWith("_addV")) {
                String type = Namespaces.logicalType(ns.primary, name);
                if (type.startsWith("_n2_") || RESERVED_VERTICES.contains(type))
                    throw new IllegalArgumentException("Use structured operations for " + type);
            }
            var next = i + 1 < calls.size() ? calls.get(i + 1) : null;
            int end = charOffset(query, call.getStop().getStopIndex() + 1);
            int nextStart = next == null ? query.length()
                    : charOffset(query, next.getStart().getStartIndex());
            if (next == null || nextStart < end
                    || !query.substring(end, nextStart).strip().equals("."))
                throw missingKey(ns);
            var literals = new ArrayList<GremlinParser.StringLiteralContext>();
            collectStrings(next, literals);
            if (literals.size() != 2 || !next.getText().equals(
                    "property(" + literals.get(0).getText() + "," + literals.get(1).getText() + ")")
                    || !decode(literals.getFirst().getText()).equals(ns.name("identity_key")))
                throw missingKey(ns);
            String key = decode(literals.getLast().getText());
            if (key.isBlank()) throw missingKey(ns);
            us.solkirkman.jezero.bulk.SourceIds.unicode(key);
            creationKeys.put(start, key);
            keySetters.add(nextStart);
        }
        return creationKeys;
    }

    private static IllegalArgumentException missingKey(Namespaces ns) {
        return new IllegalArgumentException(
                "Raw creation requires an immediate literal property on " + ns.name("identity_key"));
    }

    private static void collectCalls(ParseTree node, List<ParserRuleContext> calls) {
        if (node instanceof ParserRuleContext c
                && GremlinParser.ruleNames[c.getRuleIndex()].matches(MUTATION)) calls.add(c);
        for (int i = 0; i < node.getChildCount(); i++) collectCalls(node.getChild(i), calls);
    }

    private static void collectStrings(
            ParseTree node, List<GremlinParser.StringLiteralContext> literals) {
        if (node instanceof GremlinParser.StringLiteralContext s) literals.add(s);
        for (int i = 0; i < node.getChildCount(); i++) collectStrings(node.getChild(i), literals);
    }

    private static String decode(String literal) {
        return StringEscapeUtils.unescapeJava(literal.substring(1, literal.length() - 1));
    }

    public static int charOffset(String query, int codePointOffset) {
        return query.offsetByCodePoints(0, codePointOffset);
    }

    public record Plan(String query, boolean mutation, String selector, boolean edgeSelector,
                       String creationId, boolean bootstrapControl) {}

    public static Plan compile(String query, Namespaces ns) {
        var tree = SafeGremlin.parse(query);
        boolean mutation = SafeGremlin.mutates(tree);
        if (mutation && tree.query().size() != 1)
            throw new IllegalArgumentException(
                    "Remote namespace mutations require one safely scoped traversal");
        if (tree.query().size() == 1
                && tree.query().getFirst().getText().equals(
                        "g.addV('" + ns.name("control") + "').iterate()")) {
            String id = ns.control(), label = ns.name("control");
            // The ID is the only match criterion. A replay must never reset a live revision.
            String command = "g.mergeV([(T.id):" + Json.string(id)
                    + "]).option(Merge.onCreate,[(T.label):" + Json.string(label)
                    + "," + Json.string(ns.name("node_id")) + ":" + Json.string(id)
                    + "," + Json.string(ns.name("namespace")) + ":" + Json.string(ns.primary)
                    + "," + Json.string(ns.name("node_type")) + ":" + Json.string(label)
                    + "," + Json.string(ns.name("contract")) + ":" + Json.string(Bulk.CONTRACT)
                    + "," + Json.string(ns.name("bulk_revision")) + ":"
                    + Json.string(ns.primary + "initial") + "]).valueMap(true)";
            return new Plan(command, true, null, false, id, true);
        }
        var keys = creations(query, tree, ns);
        var inserts = new TreeMap<Integer, String>();
        var pending = new ArrayDeque<ParseTree>();
        pending.add(tree);
        int firstMutation = Integer.MAX_VALUE;
        boolean edgeSelection = false, created = false;
        String creationId = null;
        while (!pending.isEmpty()) {
            var node = pending.removeFirst();
            if (node instanceof ParserRuleContext c) {
                String rule = GremlinParser.ruleNames[c.getRuleIndex()];
                if (rule.startsWith("traversalSourceSpawnMethod_")
                        || rule.startsWith("traversalMethod_")) {
                    String name = rule.substring(rule.indexOf('_') + 1);
                    int end = charOffset(query, c.getStop().getStopIndex() + 1);
                    if (Set.of("V", "out", "in", "both", "outV", "inV", "bothV", "otherV", "addV")
                            .contains(name)) {
                        if (!name.equals("addV"))
                            inserts.merge(end, vertexFilter(ns), String::concat);
                    } else if (Set.of("E", "outE", "inE", "bothE").contains(name))
                        inserts.merge(end, edgeFilter(ns), String::concat);
                    if (mutation && Set.of("addV", "addE", "property", "drop").contains(name)) {
                        int start = charOffset(query, c.getStart().getStartIndex());
                        firstMutation = Math.min(firstMutation, start);
                        if (Set.of("addE", "drop").contains(name))
                            throw new IllegalArgumentException(
                                    "Remote raw edge creation/removal cannot be safely scoped; use"
                                            + " structured N2 operations");
                        if (name.equals("addV")) {
                            if (created)
                                throw new IllegalArgumentException(
                                        "One raw creation per traversal");
                            created = true;
                            String label = literal(c.getText());
                            ns.requireOwnName(label);
                            creationId = TypedIds.rawVertex(ns.primary,
                                    Namespaces.logicalType(ns.primary, label), keys.get(start));
                            inserts.merge(
                                    end,
                                    ".property(T.id,"
                                            + Json.string(creationId)
                                            + ").property("
                                            + Json.string(ns.name("namespace"))
                                            + ","
                                            + Json.string(ns.primary)
                                            + ").property("
                                            + Json.string(ns.name("node_id"))
                                            + ","
                                            + Json.string(creationId)
                                            + ").property("
                                            + Json.string(ns.name("node_type"))
                                            + ","
                                            + Json.string(label)
                                            + ")",
                                    String::concat);
                        } else if (name.equals("property")) {
                            String key = literal(c.getText());
                            ns.requireOwnName(key);
                            if (Set.of(
                                            ns.name("namespace"),
                                            ns.name("node_id"),
                                            ns.name("node_type"))
                                    .contains(key))
                                throw new IllegalArgumentException(
                                        "Raw identity/owner changes are not safely scoped");
                            inserts.merge(
                                    stepDot(query, start),
                                    ".filter(__.has("
                                            + Json.string(ns.name("namespace"))
                                            + ","
                                            + Json.string(ns.primary)
                                            + "))",
                                    String::concat);
                        }
                    }
                    if (mutation
                            && Set.of(
                                            "select",
                                            "cap",
                                            "unfold",
                                            "properties",
                                            "propertyMap",
                                            "valueMap",
                                            "elementMap",
                                            "path",
                                            "choose",
                                            "coalesce",
                                            "sideEffect",
                                            "repeat",
                                            "union",
                                            "optional",
                                            "map",
                                            "flatMap",
                                            "from",
                                            "to")
                                    .contains(name))
                        throw new IllegalArgumentException(
                                "Remote mutation shape cannot be safely scoped");
                }
            }
            for (int i = 0; i < node.getChildCount(); i++) pending.add(node.getChild(i));
        }
        String selector = null;
        if (mutation && !created) {
            int end = stepDot(query, firstMutation);
            selector = query.substring(0, end);
            String text = selector.replaceAll("\\s+", "");
            edgeSelection = text.startsWith("g.E(") || text.matches(".*\\.(?:outE|inE|bothE)\\(.*");
            selector = compile(selector, ns).query;
        }
        StringBuilder result = new StringBuilder(query);
        for (var e : inserts.descendingMap().entrySet()) result.insert(e.getKey(), e.getValue());
        return new Plan(result.toString(), mutation, selector, edgeSelection, creationId, false);
    }

    private static int stepDot(String query, int start) {
        int i = start - 1;
        while (i >= 0 && Character.isWhitespace(query.charAt(i))) i--;
        if (i < 0 || query.charAt(i) != '.') throw new IllegalArgumentException("Expected a step");
        return i;
    }

    private static String literal(String call) {
        int i = call.indexOf('(') + 1;
        if (call.startsWith("property(")
                && i < call.length()
                && call.charAt(i) != '\''
                && call.charAt(i) != '"') {
            int comma = call.indexOf(',', i);
            String cardinality = comma < 0 ? "" : call.substring(i, comma);
            if (!Set.of(
                            "single",
                            "set",
                            "list",
                            "Cardinality.single",
                            "Cardinality.set",
                            "Cardinality.list")
                    .contains(cardinality))
                throw new IllegalArgumentException(
                        "A static physical property key is required; native identity tokens are"
                                + " unavailable");
            i = comma + 1;
        }
        if (i >= call.length() || (call.charAt(i) != '\'' && call.charAt(i) != '"'))
            throw new IllegalArgumentException("Static physical name required");
        int begin = i;
        char quote = call.charAt(i++);
        boolean escape = false;
        for (; i < call.length(); i++) {
            char c = call.charAt(i);
            if (escape) {
                escape = false;
            } else if (c == '\\') escape = true;
            else if (c == quote) return decode(call.substring(begin, i + 1));
        }
        throw new IllegalArgumentException("Invalid physical name");
    }
}
