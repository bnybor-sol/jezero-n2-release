/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;

class BindingPlanRetentionTest {
    @TempDir Path directory;

    @Test
    void equivalentReplansReuseBackingAndReplacementRetiresThePriorPlan() throws Exception {
        var namespace = new Namespaces("sol_n2_", List.of());
        var graph = namespace.run(SourceContractTest.NativeFixture::new);
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        try (var scope = namespace.enter(); var service = new BulkService(graph, config, directory)) {
            var state =
                    m(
                            "key", "binding-progress",
                            "tool", "bind_source_concepts",
                            "plan", m("concept_contract", TypedIds.CONCEPT, "units", List.of(m("hash", "one"))),
                            "binding_request", m(),
                            "binding_assertions", m(),
                            "binding_edge_assertions", m());

            service.replaceBindingPlan(state);
            String first = text(state, "binding_plan_key");
            long files = jsonFiles();

            service.replaceBindingPlan(state);
            assertEquals(first, state.get("binding_plan_key"));
            assertEquals(files, jsonFiles());

            state.put(
                    "plan",
                    m("concept_contract", TypedIds.CONCEPT, "units", List.of(m("hash", "two"))));
            service.replaceBindingPlan(state);
            assertNotEquals(first, state.get("binding_plan_key"));
            assertEquals(files, jsonFiles());
        }
    }

    private long jsonFiles() throws Exception {
        try (var paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".json")).count();
        }
    }
}
