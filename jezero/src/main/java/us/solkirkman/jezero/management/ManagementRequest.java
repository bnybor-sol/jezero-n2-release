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

package us.solkirkman.jezero.management;

import us.solkirkman.jezero.json.Json;

import java.util.*;

/** Strict wire contract, shared by the providers and the MCP schema. */
public final class ManagementRequest {
    private ManagementRequest() {}

    public static final List<String> OPERATIONS =
            List.of(
                    "capabilities",
                    "inspect_schema",
                    "ensure_schema",
                    "inspect_indexes",
                    "ensure_index",
                    "maintain_index",
                    "get_operation");

    public static Map<String, Object> validate(Map<String, Object> input) {
        if (input == null) throw new IllegalArgumentException("Management request is required");
        String op = text(input, "operation");
        switch (op) {
            case "capabilities", "inspect_schema", "inspect_indexes" -> fields(input, "operation");
            case "get_operation" -> {
                fields(input, "operation", "operation_id");
                text(input, "operation_id");
            }
            case "ensure_schema" -> {
                fields(input, "operation", "operation_id", "schema");
                text(input, "operation_id");
                var schema = object(input.get("schema"));
                fields(schema, "vertices", "edges", "properties");
                if (schema.isEmpty())
                    throw new IllegalArgumentException("schema must not be empty");
                for (String kind : List.of("vertices", "edges", "properties")) {
                    var names = new HashSet<String>();
                    for (var def : objects(schema.getOrDefault(kind, List.of()))) {
                        String name = text(def, "name");
                        if (!names.add(name))
                            throw new IllegalArgumentException("Duplicate schema name");
                        switch (kind) {
                            case "vertices" -> fields(def, "name");
                            case "edges" -> {
                                fields(def, "name", "multiplicity");
                                choice(
                                        def,
                                        "multiplicity",
                                        "MULTI",
                                        "SIMPLE",
                                        "MANY2ONE",
                                        "ONE2MANY",
                                        "ONE2ONE");
                            }
                            case "properties" -> {
                                fields(def, "name", "type", "cardinality");
                                choice(
                                        def, "type", "string", "boolean", "integer", "long",
                                        "float", "double", "date", "uuid");
                                choice(def, "cardinality", "SINGLE", "SET", "LIST");
                            }
                        }
                    }
                }
                Set<String> all = new HashSet<>();
                for (Object v : schema.values())
                    for (var def : objects(v))
                        if (!all.add(text(def, "name")))
                            throw new IllegalArgumentException(
                                    "Schema names must be globally distinct");
            }
            case "ensure_index" -> {
                fields(input, "operation", "operation_id", "index");
                text(input, "operation_id");
                index(object(input.get("index")));
            }
            case "maintain_index" -> {
                fields(input, "operation", "operation_id", "name", "relation", "action", "expect");
                text(input, "operation_id");
                text(input, "name");
                if (input.containsKey("relation")) text(input, "relation");
                choice(input, "action", "register", "reindex", "enable", "disable", "remove");
                var expect = object(input.get("expect"));
                fields(expect, "fingerprint", "states");
                text(expect, "fingerprint");
                strings(expect.get("states"));
            }
            default -> throw new IllegalArgumentException("Unsupported management operation");
        }
        return object(Json.parse(Json.string(input)));
    }

    private static void index(Map<String, Object> i) {
        fields(
                i,
                "name",
                "kind",
                "element",
                "keys",
                "unique",
                "label",
                "backend",
                "relation",
                "direction",
                "order");
        text(i, "name");
        choice(i, "kind", "composite", "mixed", "relation");
        choice(i, "element", "vertex", "edge", "property");
        var keys = strings(i.get("keys"));
        if (new HashSet<>(keys).size() != keys.size())
            throw new IllegalArgumentException("Duplicate index key");
        if (!(i.get("unique") instanceof Boolean))
            throw new IllegalArgumentException("unique must be a boolean");
        for (String key : List.of("label", "backend", "relation"))
            if (i.containsKey(key)) text(i, key);
        String kind = text(i, "kind");
        if (kind.equals("relation")) {
            text(i, "relation");
            choice(i, "direction", "OUT", "IN", "BOTH");
            choice(i, "order", "asc", "desc");
            if (i.containsKey("label")
                    || i.containsKey("backend")
                    || Boolean.TRUE.equals(i.get("unique")))
                throw new IllegalArgumentException(
                        "Relation indexes cannot be unique, label restricted or mixed");
            if (text(i, "element").equals("vertex"))
                throw new IllegalArgumentException(
                        "Relation indexes require edge or property element");
            if (text(i, "element").equals("property") && !text(i, "direction").equals("OUT"))
                throw new IllegalArgumentException("Property relation index direction must be OUT");
        } else {
            if (i.containsKey("relation") || i.containsKey("direction") || i.containsKey("order"))
                throw new IllegalArgumentException("Relation options require relation kind");
            if (kind.equals("mixed")) {
                text(i, "backend");
                if (Boolean.TRUE.equals(i.get("unique")))
                    throw new IllegalArgumentException("Mixed indexes do not enforce uniqueness");
            } else if (i.containsKey("backend"))
                throw new IllegalArgumentException("Composite index has no mixed backend");
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> object(Object value) {
        if (!(value instanceof Map<?, ?> m)
                || m.keySet().stream().anyMatch(k -> !(k instanceof String)))
            throw new IllegalArgumentException("Expected an object");
        return (Map<String, Object>) m;
    }

    public static List<Map<String, Object>> objects(Object value) {
        if (!(value instanceof List<?> list))
            throw new IllegalArgumentException("Expected an array");
        return list.stream().map(ManagementRequest::object).toList();
    }

    public static List<String> strings(Object value) {
        if (!(value instanceof List<?> list)
                || list.isEmpty()
                || list.stream().anyMatch(v -> !(v instanceof String s) || s.isBlank()))
            throw new IllegalArgumentException("Expected a nonempty string array");
        return list.stream().map(String.class::cast).toList();
    }

    public static String text(Map<String, Object> map, String key) {
        if (!(map.get(key) instanceof String s)
                || s.isBlank()
                || s.length() > 256
                || s.indexOf('\0') >= 0)
            throw new IllegalArgumentException(
                    key + " must be a nonempty string of at most 256 characters");
        return s;
    }

    private static void choice(Map<String, Object> map, String key, String... choices) {
        if (!List.of(choices).contains(text(map, key)))
            throw new IllegalArgumentException("Unsupported " + key);
    }

    public static void fields(Map<String, Object> map, String... allowed) {
        if (!Set.of(allowed).containsAll(map.keySet()))
            throw new IllegalArgumentException("Unknown management field");
    }

    private static Map<String, Object> obj(Map<String, Object> properties, String... required) {
        return Map.of(
                "type",
                "object",
                "properties",
                properties,
                "required",
                List.of(required),
                "additionalProperties",
                false);
    }

    private static Map<String, Object> string() {
        return Map.of("type", "string", "minLength", 1, "maxLength", 256);
    }

    private static Map<String, Object> enumeration(String... v) {
        return Map.of("type", "string", "enum", List.of(v));
    }

    private static Map<String, Object> array(Object items) {
        return Map.of("type", "array", "items", items);
    }

    public static Map<String, Object> schema() {
        var name = string();
        var keys = Map.of("type", "array", "items", string(), "minItems", 1, "uniqueItems", true);
        var schema =
                obj(
                        Map.of(
                                "vertices",
                                array(obj(Map.of("name", name), "name")),
                                "edges",
                                array(
                                        obj(
                                                Map.of(
                                                        "name",
                                                        name,
                                                        "multiplicity",
                                                        enumeration(
                                                                "MULTI",
                                                                "SIMPLE",
                                                                "MANY2ONE",
                                                                "ONE2MANY",
                                                                "ONE2ONE")),
                                                "name",
                                                "multiplicity")),
                                "properties",
                                array(
                                        obj(
                                                Map.of(
                                                        "name",
                                                        name,
                                                        "type",
                                                        enumeration(
                                                                "string", "boolean", "integer",
                                                                "long", "float", "double", "date",
                                                                "uuid"),
                                                        "cardinality",
                                                        enumeration("SINGLE", "SET", "LIST")),
                                                "name",
                                                "type",
                                                "cardinality"))));
        var index =
                obj(
                        Map.ofEntries(
                                Map.entry("name", name),
                                Map.entry("kind", enumeration("composite", "mixed", "relation")),
                                Map.entry("element", enumeration("vertex", "edge", "property")),
                                Map.entry("keys", keys),
                                Map.entry("unique", Map.of("type", "boolean")),
                                Map.entry("label", name),
                                Map.entry("backend", name),
                                Map.entry("relation", name),
                                Map.entry("direction", enumeration("OUT", "IN", "BOTH")),
                                Map.entry("order", enumeration("asc", "desc"))),
                        "name",
                        "kind",
                        "element",
                        "keys",
                        "unique");
        List<Object> variants = new ArrayList<>();
        for (String op : OPERATIONS) {
            Map<String, Object> p = new LinkedHashMap<>();
            p.put("operation", enumeration(op));
            p.put("namespace", Map.of("type", "string", "pattern", "^[A-Za-z_][A-Za-z0-9_]{0,127}$"));
            List<String> required = new ArrayList<>(List.of("operation"));
            if (List.of("ensure_schema", "ensure_index", "maintain_index", "get_operation")
                    .contains(op)) {
                p.put("operation_id", name);
                required.add("operation_id");
            }
            if (op.equals("ensure_schema")) {
                p.put("schema", schema);
                required.add("schema");
            }
            if (op.equals("ensure_index")) {
                p.put("index", index);
                required.add("index");
            }
            if (op.equals("maintain_index")) {
                p.put("name", name);
                p.put("relation", name);
                p.put("action", enumeration("register", "reindex", "enable", "disable", "remove"));
                p.put(
                        "expect",
                        obj(Map.of("fingerprint", name, "states", keys), "fingerprint", "states"));
                required.addAll(List.of("name", "action", "expect"));
            }
            variants.add(obj(p, required.toArray(String[]::new)));
        }
        // MCP requires an object at the root. Variants refine its operation-specific fields.
        return Map.of(
                "type",
                "object",
                "properties",
                Map.of("operation", enumeration(OPERATIONS.toArray(String[]::new))),
                "required",
                List.of("operation"),
                "oneOf",
                variants);
    }
}
