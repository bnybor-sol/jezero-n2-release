/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.fail;
import static us.solkirkman.jezero.bulk.Bulk.normalize;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Loads the operator-provisioned English thesaurus only for enabled searches. */
final class OfflineThesaurus {
    private static final String HEADER = "# n2-thesaurus-v1\t";
    private final Path file;
    private BasicFileAttributes attributes;
    private Index cached;

    OfflineThesaurus(Path file) {
        this.file = file;
    }

    record Index(String resource, Map<String, List<String>> synonyms, Map<String, List<String>> antonyms) {
        List<String> entries(String term, boolean contrast) {
            return (contrast ? antonyms : synonyms).getOrDefault(normalize(term), List.of());
        }
    }

    synchronized Index index() {
        try {
            var current = Files.readAttributes(file, BasicFileAttributes.class);
            if (!current.isRegularFile() || !Files.isReadable(file))
                throw new IOException("Expected a readable regular file");
            if (cached == null || !Objects.equals(current.fileKey(), attributes.fileKey())
                    || !current.lastModifiedTime().equals(attributes.lastModifiedTime())
                    || current.size() != attributes.size()) {
                try (var input = Files.newBufferedReader(file)) {
                    String header = input.readLine();
                    if (header == null || !header.startsWith(HEADER) || header.substring(HEADER.length()).isBlank())
                        throw new IOException("Invalid thesaurus version header");
                    var synonyms = new HashMap<String, List<String>>();
                    var antonyms = new HashMap<String, List<String>>();
                    for (String line; (line = input.readLine()) != null; ) {
                        if (line.isEmpty() || line.startsWith("#")) continue;
                        var fields = line.split("\t", -1);
                        if (fields.length != 3 || fields[1].isBlank() || fields[2].isBlank())
                            throw new IOException("Invalid thesaurus row");
                        var entries = switch (fields[0]) {
                            case "synonym" -> synonyms;
                            case "antonym" -> antonyms;
                            default -> throw new IOException("Invalid thesaurus relation");
                        };
                        entries.computeIfAbsent(normalize(fields[1]), ignored -> new ArrayList<>()).add(fields[2]);
                    }
                    if (synonyms.isEmpty() || antonyms.isEmpty())
                        throw new IOException("Thesaurus must contain both relation types");
                    cached = new Index(header.substring(HEADER.length()), synonyms, antonyms);
                    attributes = current;
                }
            }
            return cached;
        } catch (IOException e) {
            fail("THESAURUS_CONFIGURATION", "English thesaurus is missing, unreadable, or invalid: " + file);
            throw new AssertionError(e);
        }
    }
}
