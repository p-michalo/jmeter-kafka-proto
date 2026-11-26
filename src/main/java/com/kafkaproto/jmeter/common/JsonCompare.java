package com.kafkaproto.jmeter.common;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Semantic comparison of a source JSON (e.g. a hand-written message file) with JSON decoded from protobuf.
 * It tolerates what the protobuf JSON mapping changes without changing the message:
 * <ul>
 *   <li>field name style: {@code proto_name}, {@code protoName} and {@code proto_Name} are the same field;</li>
 *   <li>proto3 default values: a missing field equals {@code 0}, {@code false}, {@code ""}, {@code []}, {@code {}} or
 *       {@code null};</li>
 *   <li>number formats: {@code 5}, {@code 5.0} and {@code "5"} (int64 is printed as a string) are equal.</li>
 * </ul>
 * Everything else (values, array order and length, nested content) must match.
 */
public final class JsonCompare {

    private static final int MAX_VALUE_CHARS = 120;

    private JsonCompare() {
    }

    /** True if both JSON texts describe the same message. */
    public static boolean equal(String expected, String actual) {
        return differences(expected, actual, 1).isEmpty();
    }

    /**
     * @param max maximum number of differences to report (at least 1)
     * @return differences as {@code path: expected X, actual Y}; empty when equal
     */
    public static List<String> differences(String expected, String actual, int max) {
        List<String> out = new ArrayList<>();
        JsonElement e;
        JsonElement a;
        try {
            e = JsonParser.parseString(expected == null ? "null" : expected);
        } catch (RuntimeException ex) {
            out.add("$: expected is not valid JSON: " + ex.getMessage());
            return out;
        }
        try {
            a = JsonParser.parseString(actual == null ? "null" : actual);
        } catch (RuntimeException ex) {
            out.add("$: actual is not valid JSON: " + ex.getMessage());
            return out;
        }
        compare("$", e, a, out, Math.max(1, max));
        return out;
    }

    /** Same as {@link #differences(String, String, int)} for already parsed trees. */
    public static List<String> differences(JsonElement expected, JsonElement actual, int max) {
        List<String> out = new ArrayList<>();
        compare("$", expected, actual, out, Math.max(1, max));
        return out;
    }

    private static void compare(String path, JsonElement e, JsonElement a, List<String> out, int max) {
        if (out.size() >= max) {
            return;
        }
        boolean eMissing = isDefault(e);
        boolean aMissing = isDefault(a);
        if (eMissing && aMissing) {
            return;
        }
        if (e != null && a != null && e.isJsonObject() && a.isJsonObject()) {
            Map<String, Map.Entry<String, JsonElement>> en = normalized(e.getAsJsonObject());
            Map<String, Map.Entry<String, JsonElement>> an = normalized(a.getAsJsonObject());
            for (Map.Entry<String, Map.Entry<String, JsonElement>> x : en.entrySet()) {
                Map.Entry<String, JsonElement> other = an.get(x.getKey());
                compare(path + "." + x.getValue().getKey(), x.getValue().getValue(),
                        other == null ? null : other.getValue(), out, max);
            }
            for (Map.Entry<String, Map.Entry<String, JsonElement>> x : an.entrySet()) {
                if (!en.containsKey(x.getKey())) {
                    compare(path + "." + x.getValue().getKey(), null, x.getValue().getValue(), out, max);
                }
            }
            return;
        }
        if (e != null && a != null && e.isJsonArray() && a.isJsonArray()) {
            JsonArray ea = e.getAsJsonArray();
            JsonArray aa = a.getAsJsonArray();
            if (ea.size() != aa.size()) {
                out.add(path + ": array size expected " + ea.size() + ", actual " + aa.size());
            }
            for (int i = 0; i < Math.min(ea.size(), aa.size()); i++) {
                compare(path + "[" + i + "]", ea.get(i), aa.get(i), out, max);
            }
            return;
        }
        if (e != null && a != null && e.isJsonPrimitive() && a.isJsonPrimitive()
                && samePrimitive(e.getAsJsonPrimitive(), a.getAsJsonPrimitive())) {
            return;
        }
        out.add(path + ": expected " + show(e) + ", actual " + show(a));
    }

    /** Field name without style differences: lower case, no underscores. */
    static String normalizeName(String name) {
        return name.replace("_", "").toLowerCase(Locale.ROOT);
    }

    private static Map<String, Map.Entry<String, JsonElement>> normalized(JsonObject o) {
        Map<String, Map.Entry<String, JsonElement>> m = new LinkedHashMap<>();
        for (Map.Entry<String, JsonElement> en : o.entrySet()) {
            m.put(normalizeName(en.getKey()), en);
        }
        return m;
    }

    private static boolean samePrimitive(JsonPrimitive e, JsonPrimitive a) {
        if (e.isBoolean() || a.isBoolean()) {
            return e.getAsString().equalsIgnoreCase(a.getAsString());
        }
        BigDecimal en = number(e);
        BigDecimal an = number(a);
        if (en != null && an != null && (e.isNumber() || a.isNumber())) {
            return en.compareTo(an) == 0;
        }
        return e.getAsString().equals(a.getAsString());
    }

    private static BigDecimal number(JsonPrimitive p) {
        try {
            return new BigDecimal(p.getAsString().trim());
        } catch (RuntimeException ex) {
            return null;
        }
    }

    /** Missing, null and proto3 default values are all treated as "not set". */
    private static boolean isDefault(JsonElement x) {
        if (x == null || x instanceof JsonNull) {
            return true;
        }
        if (x.isJsonArray()) {
            return x.getAsJsonArray().isEmpty();
        }
        if (x.isJsonObject()) {
            return x.getAsJsonObject().isEmpty();
        }
        JsonPrimitive p = x.getAsJsonPrimitive();
        if (p.isBoolean()) {
            return !p.getAsBoolean();
        }
        if (p.isNumber()) {
            BigDecimal n = number(p);
            return n != null && n.signum() == 0;
        }
        return p.getAsString().isEmpty();
    }

    private static String show(JsonElement x) {
        if (x == null) {
            return "<missing>";
        }
        String s = x.toString();
        return s.length() <= MAX_VALUE_CHARS ? s : s.substring(0, MAX_VALUE_CHARS) + "...(" + s.length() + " chars)";
    }
}
