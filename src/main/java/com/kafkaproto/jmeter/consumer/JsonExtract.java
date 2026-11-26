package com.kafkaproto.jmeter.consumer;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;

/**
 * Cuts one part out of a decoded message (e.g. {@code $.value}) and returns the remainder separately, so the sampler
 * can return only the useful payload and log what was dropped.
 */
public final class JsonExtract {

    /** Extracted part and the message without it. */
    public static final class Result {
        private final String extracted;
        private final String remainder;

        Result(String extracted, String remainder) {
            this.extracted = extracted;
            this.remainder = remainder;
        }

        /** JSON text of the extracted node; a string field holding JSON is unwrapped to that JSON. */
        public String extracted() {
            return extracted;
        }

        /** The message with the extracted node removed (what gets cut off). */
        public String remainder() {
            return remainder;
        }
    }

    private JsonExtract() {
    }

    /**
     * @param json  decoded message JSON
     * @param path  definite JSONPath, e.g. {@code $.value} or {@code $.payload.data}
     * @throws IllegalArgumentException if the path is invalid, not definite or not present in the message
     */
    public static Result extract(String json, String path) {
        JsonPath p;
        try {
            p = JsonPath.compile(path.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid extract JSONPath '" + path + "': " + e.getMessage(), e);
        }
        if (!p.isDefinite()) {
            throw new IllegalArgumentException("Extract JSONPath must point to a single node (no filters/wildcards): "
                    + path);
        }
        Configuration conf = Configuration.defaultConfiguration();
        Object node;
        try {
            node = JsonPath.using(conf).parse(json).read(p);
        } catch (PathNotFoundException e) {
            throw new IllegalArgumentException("Extract JSONPath '" + path + "' not found in the message. "
                    + hint(json, p.getPath()), e);
        }
        String extracted = node instanceof String ? unwrapJsonString((String) node)
                : conf.jsonProvider().toJson(node);
        String remainder;
        if ("$".equals(p.getPath())) {
            remainder = "{}";
        } else {
            DocumentContext copy = JsonPath.using(conf).parse(json);
            copy.delete(p);
            remainder = copy.jsonString();
        }
        return new Result(extracted, remainder);
    }

    /** Top-level keys plus full paths of fields named like the last segment of the requested path. */
    static String hint(String json, String compiledPath) {
        JsonElement root;
        try {
            root = JsonParser.parseString(json);
        } catch (RuntimeException e) {
            return "Message is not valid JSON.";
        }
        StringBuilder sb = new StringBuilder();
        if (root.isJsonObject()) {
            sb.append("Top-level fields: ").append(root.getAsJsonObject().keySet()).append('.');
        }
        // compiled form is like $['a']['b'] - take the last quoted name
        java.util.regex.Matcher mm = java.util.regex.Pattern.compile("\\['([^']*)'\\]").matcher(compiledPath);
        String last = null;
        while (mm.find()) {
            last = mm.group(1);
        }
        if (last != null) {
            java.util.List<String> found = new java.util.ArrayList<>();
            collect(root, "$", last, found);
            if (!found.isEmpty()) {
                sb.append(" Fields named '").append(last).append("': ").append(found).append('.');
            }
        }
        return sb.toString();
    }

    private static void collect(JsonElement el, String at, String name, java.util.List<String> out) {
        if (out.size() >= 10) {
            return;
        }
        if (el.isJsonObject()) {
            for (java.util.Map.Entry<String, JsonElement> en : el.getAsJsonObject().entrySet()) {
                String child = at + "." + en.getKey();
                if (en.getKey().equalsIgnoreCase(name) && out.size() < 10) {
                    out.add(child);
                }
                collect(en.getValue(), child, name, out);
            }
        } else if (el.isJsonArray()) {
            for (int i = 0; i < el.getAsJsonArray().size(); i++) {
                collect(el.getAsJsonArray().get(i), at + "[" + i + "]", name, out);
            }
        }
    }

    /** A string field that itself contains a JSON object/array is returned as that JSON; other strings as is. */
    static String unwrapJsonString(String s) {
        String t = s.trim();
        if (t.startsWith("{") || t.startsWith("[")) {
            try {
                JsonElement el = JsonParser.parseString(t);
                if (el.isJsonObject() || el.isJsonArray()) {
                    return el.toString();
                }
            } catch (RuntimeException ignored) {
                // not JSON - keep the plain string
            }
        }
        return s;
    }
}
