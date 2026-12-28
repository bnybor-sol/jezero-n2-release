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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Public ordinary-code identity/lookup helpers. Lengths describe UTF-8 bytes, not Java characters.
 */
public final class TypedIds {
    public static final String SOURCE = "n2-source-sha256-v3", CONCEPT = "n2-concept-sha256-v3";

    public static boolean supportsConceptContract(Object contract) {
        return CONCEPT.equals(contract);
    }

    private TypedIds() {}

    public static String hashFields(String... fields) {
        return hashFieldsFor(Namespaces.current().primary, fields);
    }

    public static String hashFieldsFor(String owner, String... fields) {
        var bytes = new ByteArrayOutputStream();
        for (String field : fields) {
            SourceIds.unicode(field);
            byte[] raw = field.getBytes(StandardCharsets.UTF_8);
            bytes.writeBytes(ByteBuffer.allocate(8).putLong(raw.length).array());
            bytes.writeBytes(raw);
        }
        return Namespaces.digest(owner, bytes.toByteArray());
    }

    public static String writeAdmission(String owner) {
        return hashFieldsFor(owner, "n2-write-admission-v1", Namespaces.control(owner));
    }

    public static String securityPrincipal(String namespace, String subject) {
        return hashFieldsFor(namespace, "n2-security-principal-v1", namespace, subject);
    }

    public static String rawVertex(String owner, String type, String key) {
        return hashFieldsFor(owner, "n2-raw-vertex-v1", type, key);
    }

    public static String rawEdge(
            String owner, String role, String out, String in, String key) {
        Namespaces.owner(out);
        Namespaces.owner(in);
        return hashFieldsFor(owner, "n2-raw-edge-v1", role, out, in, key);
    }

    public static String storedConceptBody(String input) {
        SourceIds.unicode(input);
        String stored = trim(input);
        if (stored.isEmpty())
            fail("INVALID_REQUEST", "Empty concept body after outer whitespace trimming");
        return stored;
    }

    public static String concept(String type, String storedBody) {
        return concept(type, "und", storedBody);
    }

    public static String concept(String type, String language, String storedBody) {
        verifyConceptBody(type, storedBody);
        return hashFields(CONCEPT, type, conceptLanguage(language), storedBody);
    }

    /** Tags are case-insensitive. Subtags remain part of the identity. */
    public static String conceptLanguage(String language) {
        if (language == null || trim(language).isEmpty())
            fail("INVALID_REQUEST", "A concept language is required");
        String tag = trim(language);
        try {
            new Locale.Builder().setLanguageTag(tag);
        } catch (IllformedLocaleException error) {
            fail("INVALID_REQUEST", "Concept language must be a well-formed language tag");
        }
        return tag.toLowerCase(Locale.ROOT);
    }

    private static void verifyConceptBody(String type, String storedBody) {
        if (!Set.of("concept_leaf", "concept_branch").contains(type))
            fail("WRONG_TYPE", "Content identity requires a concept leaf or branch");
        SourceIds.unicode(storedBody);
        if (trim(storedBody).isEmpty()) fail("INVALID_REQUEST", "Blank concept body");
    }

    public static String root(String exact) {
        return hashFields("source_root", exact);
    }

    public static String child(String type, String parent, long index) {
        if (!Set.of("source_edge", "source_branch", "source_leaf").contains(type)
                || !SourceIds.canonical(parent)
                || index < 0)
            fail(
                    "INVALID_ID",
                    "Typed source position requires exact type, lowercase parent hash and"
                            + " nonnegative integer");
        return new Namespaces(Namespaces.owner(parent), List.of())
                .run(() -> hashFields(type, parent, Long.toString(index)));
    }

    public static void verifyConcept(Map<String, Object> node) {
        if (!Set.of("concept_leaf", "concept_branch").contains(type(node))) return;
        if (!SourceIds.canonical(nodeId(node)))
            fail(
                    "CONCEPT_CONFLICT",
                    "Concept data does not use corrected typed identities; reset incompatible"
                            + " prototype data");
        Object contract = node.get("n2_concept_contract");
        if (!supportsConceptContract(contract))
            fail("UNSUPPORTED_CONTRACT", "Unknown managed concept contract");
        String language = text(node, "concept_language");
        if (!language.equals(conceptLanguage(language)))
            fail("CONCEPT_CONFLICT", "Stored concept language is not canonical");
        if (!nodeId(node)
                .equals(
                        new Namespaces(Namespaces.owner(nodeId(node)), List.of())
                                .run(() -> concept(type(node), language, text(node, "node_content")))))
            fail("CONCEPT_CONFLICT", "Concept digest does not match its immutable fields");
    }

    /** Exact body lookup is a candidate, not an adjudicated sense or a full query-tree match. */
    public static Map<String, Object> lookup(BulkGraph.Reader reader, String type, String input) {
        return lookup(reader, type, "und", input);
    }

    public static Map<String, Object> lookup(BulkGraph.Reader reader, String type, String language, String input) {
        String stored = storedConceptBody(input), id = concept(type, language, stored);
        return lookupConcept(reader, type, stored, id);
    }

    private static Map<String, Object> lookupConcept(BulkGraph.Reader reader, String type,
                                                     String stored, String id) {
        var found = reader.node(id);
        if (found == null) return null;
        if (!type.equals(found.get("node_type")) || !stored.equals(found.get("node_content"))
                || !CONCEPT.equals(found.get("n2_concept_contract")))
            fail(
                    "CONCEPT_CONFLICT",
                    "Typed content identity is occupied by an incompatible record");
        verifyConcept(found);
        return found;
    }
}
