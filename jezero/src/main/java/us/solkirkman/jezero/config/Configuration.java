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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Properties;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class Configuration {
    public static final String DIRECTORY = "jezero.config.directory";
    private static final Pattern ENV = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}");

    private Configuration() {}

    public static Properties load(Path file) throws IOException {
        return load(file, System::getenv);
    }

    static Properties load(Path file, Function<String, String> environment) throws IOException {
        Properties properties = new Properties();
        Path absolute = file.toAbsolutePath().normalize();
        try (var reader = Files.newBufferedReader(absolute, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        for (String key : properties.stringPropertyNames()) {
            Matcher matcher = ENV.matcher(properties.getProperty(key));
            StringBuilder value = new StringBuilder();
            while (matcher.find()) {
                String replacement = environment.apply(matcher.group(1));
                if (replacement == null) {
                    throw new IllegalArgumentException(
                            "Missing environment variable for " + key + ": " + matcher.group(1));
                }
                matcher.appendReplacement(value, Matcher.quoteReplacement(replacement));
            }
            matcher.appendTail(value);
            properties.setProperty(key, value.toString());
        }
        properties.setProperty(DIRECTORY, absolute.getParent().toString());
        return properties;
    }

    public static String required(Properties config, String key) {
        String value = config.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(key + " is required");
        }
        return value.strip();
    }

    public static String text(Properties config, String key, String fallback) {
        return config.getProperty(key, fallback).strip();
    }

    public static int integer(Properties config, String key, int fallback, int min, int max) {
        try {
            int value = Integer.parseInt(text(config, key, Integer.toString(fallback)));
            if (value < min || value > max) {
                throw new NumberFormatException();
            }
            return value;
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
        }
    }

    public static boolean flag(Properties config, String key, boolean fallback) {
        String value = text(config, key, Boolean.toString(fallback)).toLowerCase(Locale.ROOT);
        if (!value.equals("true") && !value.equals("false")) {
            throw new IllegalArgumentException(key + " must be true or false");
        }
        return Boolean.parseBoolean(value);
    }

    public static Path path(Properties config, String key) {
        Path path = Path.of(required(config, key));
        if (!path.isAbsolute()) {
            path = Path.of(config.getProperty(DIRECTORY, ".")).resolve(path);
        }
        return path.toAbsolutePath().normalize();
    }
}
