// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.neptune.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import us.solkirkman.jezero.config.Namespaces;

/** Compiles one batch of address-checked local scalar creates from the managed journal. */
record OpenCypherSourceWrite(String query, Map<String,Object> parameters, int count) {
    static OpenCypherSourceWrite compile(Namespaces ns, List<Map<String,Object>> changes) {
        if (ns.reads.size() != 1 || changes.isEmpty()) return null;
        var nodes = new LinkedHashMap<String,List<Map<String,Object>>>();
        var edges = new LinkedHashMap<String,List<Map<String,Object>>>();
        var nodeIds = new LinkedHashSet<String>();
        var edgeIds = new LinkedHashSet<String>();
        var endpoints = new LinkedHashSet<String>();
        var stagingOwners = new LinkedHashSet<String>();
        for (var change : changes) {
            String kind = text(change, "kind");
            var image = obj(change.get("image"));
            if (kind.equals("node")) {
                String id = nodeId(image);
                ns.requireOwned(id);
                addOwner(image, stagingOwners, ns);
                var properties = physicalProperties(ns, image);
                if (properties == null || !nodeIds.add(id)) return null;
                nodes.computeIfAbsent(ns.name(type(image)), label -> new ArrayList<>())
                        .add(m("id", id, "props", properties));
            } else if (kind.equals("edge") && !image.containsKey("foreign_generation")) {
                String id = text(image, "id");
                ns.requireOwned(id);
                String out = text(image, "out"), in = text(image, "in");
                if (!ns.owned(out) || !ns.owned(in) || !edgeIds.add(id)) return null;
                var properties = physicalProperties(ns, obj(image.get("properties")));
                if (properties == null) return null;
                addOwner(obj(image.get("properties")), stagingOwners, ns);
                properties.put(ns.name("edge_id"), id);
                edges.computeIfAbsent(ns.name(text(image, "label")), label -> new ArrayList<>())
                        .add(m("id", id, "out", out, "in", in, "props", properties));
                endpoints.add(out);
                endpoints.add(in);
            } else {
                return null;
            }
        }
        endpoints.removeAll(nodeIds);
        return build(ns, nodes, edges, nodeIds, edgeIds, endpoints, stagingOwners);
    }

    private static void addOwner(Map<String, Object> properties, Set<String> owners, Namespaces ns) {
        if (properties.get("write_owner") instanceof String owner) {
            ns.requireOwned(owner);
            owners.add(owner);
        }
    }

    private static Map<String,Object> physicalProperties(Namespaces ns, Map<String,Object> source) {
        var properties = new LinkedHashMap<String,Object>();
        for (var entry : source.entrySet()) {
            Object value = entry.getValue();
            if (!(value instanceof String || value instanceof Boolean || value instanceof Number))
                return null;
            properties.put(ns.name(entry.getKey()), ns.storedValue(entry.getKey(), value));
        }
        properties.put(ns.name("namespace"), ns.primary);
        return properties;
    }

    private static OpenCypherSourceWrite build(Namespaces ns,
            Map<String,List<Map<String,Object>>> nodes, Map<String,List<Map<String,Object>>> edges,
            Set<String> nodeIds, Set<String> edgeIds, Set<String> endpoints, Set<String> stagingOwners) {
        var parameters = m();
        String nodeId = ns.name("node_id"), namespace = ns.name("namespace");
        var query = new StringBuilder("WITH 0 AS written\n");
        if (!stagingOwners.isEmpty()) {
            parameters.put("stagingOwners", List.copyOf(stagingOwners));
            parameters.put("owner", ns.primary);
            query.append("UNWIND $stagingOwners AS operationId\n")
                    .append("MATCH (op:").append(ns.name("_n2_write_operation"))
                    .append(" {`~id`:operationId, ").append(namespace).append(":$owner, ")
                    .append(ns.name("write_phase")).append(":'in_progress'})\n")
                    .append("WITH written, count(op) AS activeOperations\n")
                    .append("WHERE activeOperations = size($stagingOwners)\n");
        }
        if (!nodeIds.isEmpty()) {
            parameters.put("newNodes", List.copyOf(nodeIds));
            query.append("UNWIND $newNodes AS candidate\n")
                    .append("OPTIONAL MATCH (native {`~id`:candidate})\n")
                    .append("OPTIONAL MATCH (logical {").append(nodeId).append(":candidate})\n")
                    .append("WITH written, count(native) AS nativeCount, count(logical) AS logicalCount\n")
                    .append("WHERE nativeCount = 0 AND logicalCount = 0\n");
        }
        if (!edgeIds.isEmpty()) {
            parameters.put("newEdges", List.copyOf(edgeIds));
            query.append("UNWIND $newEdges AS candidate\n")
                    .append("OPTIONAL MATCH ()-[native {`~id`:candidate}]->()\n")
                    .append("OPTIONAL MATCH ()-[logical {").append(ns.name("edge_id")).append(":candidate}]->()\n")
                    .append("WITH written, count(native) AS nativeCount, count(logical) AS logicalCount\n")
                    .append("WHERE nativeCount = 0 AND logicalCount = 0\n");
        }
        if (!endpoints.isEmpty()) {
            parameters.put("endpoints", List.copyOf(endpoints));
            parameters.put("owner", ns.primary);
            query.append("UNWIND $endpoints AS required\n")
                    .append("OPTIONAL MATCH (endpoint {").append(nodeId).append(":required})\n")
                    .append("WITH written, count(endpoint) AS found, count(CASE WHEN id(endpoint) = required AND endpoint.")
                    .append(namespace).append(" = $owner THEN 1 END) AS canonical\n")
                    .append("WHERE found = size($endpoints) AND canonical = size($endpoints)\n");
        }
        int group = 0;
        for (var batch : nodes.entrySet()) {
            String name = "v" + group++;
            parameters.put(name, batch.getValue());
            query.append("UNWIND $").append(name).append(" AS row\n")
                    .append("CREATE (created:").append(batch.getKey()).append(" {`~id`:row.id})\n")
                    .append("SET created += row.props\n");
            count(query);
        }
        for (var batch : edges.entrySet()) {
            String name = "e" + group++;
            parameters.put(name, batch.getValue());
            query.append("UNWIND $").append(name).append(" AS row\n")
                    .append("MATCH (a {`~id`:row.out}), (b {`~id`:row.in})\n")
                    .append("CREATE (a)-[created:").append(batch.getKey()).append(" {`~id`:row.id}]->(b)\n")
                    .append("SET created += row.props\n");
            count(query);
        }
        query.append("RETURN written");
        return new OpenCypherSourceWrite(query.toString(), parameters, nodeIds.size()+edgeIds.size());
    }

    private static void count(StringBuilder query) {
        query.append("WITH written, count(created) AS createdNow\n")
                .append("WITH written + createdNow AS written\n");
    }
}
