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

package us.solkirkman.jezero.json;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.TypeRef;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public final class Json {
    public static final McpJsonMapper MAPPER = McpJsonDefaults.getMapper();

    private Json() {}

    public static Object parse(String json) {
        try {
            return MAPPER.readValue(json, new TypeRef<Object>() {});
        } catch (Exception error) {
            throw new IllegalArgumentException("Invalid JSON response", error);
        }
    }

    public static Map<String, Object> object(String json) {
        return requireObject(parse(json));
    }

    public static Map<String, Object> object(byte[] json) {
        try {
            return requireObject(MAPPER.readValue(json, Object.class));
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid JSON response", e);
        }
    }

    public static Map<String, Object> object(InputStream input) throws IOException {
        if (MAPPER instanceof JacksonMcpJsonMapper mapper)
            return requireObject(mapper.getJsonMapper().readValue(input, Object.class));
        return requireObject(MAPPER.readValue(input.readAllBytes(), Object.class));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> requireObject(Object value) {
        if (!(value instanceof Map<?, ?>)) {
            throw new IllegalArgumentException("Expected a JSON object");
        }
        return (Map<String, Object>) value;
    }

    public static String string(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception error) {
            throw new IllegalArgumentException("Unable to encode query results", error);
        }
    }

    public static int bytes(Object value) {
        return utf8Length(string(value));
    }

    public static int utf8Length(String text) {
        long bytes = 0;
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch < 0x80) bytes++;
            else if (ch < 0x800) bytes += 2;
            else if (!Character.isSurrogate(ch)) bytes += 3;
            else if (Character.isHighSurrogate(ch) && i + 1 < text.length()
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else bytes++; // UTF-8 replacement byte for an unmatched surrogate.
        }
        return Math.toIntExact(bytes);
    }

    public static void write(OutputStream out, Object value) throws IOException {
        if (MAPPER instanceof JacksonMcpJsonMapper mapper) {
            mapper.getJsonMapper().writeValue(new OutputStreamWriter(out, StandardCharsets.UTF_8), value);
        } else {
            out.write(MAPPER.writeValueAsBytes(value));
        }
    }
}
