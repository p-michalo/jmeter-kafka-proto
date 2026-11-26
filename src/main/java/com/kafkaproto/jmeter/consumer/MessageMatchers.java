package com.kafkaproto.jmeter.consumer;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.kafkaproto.jmeter.common.JsonCompare;
import com.kafkaproto.jmeter.common.TraceContext;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;

import java.util.Collection;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/** Factory for the message match types offered by the wait sampler. */
public final class MessageMatchers {

    public static final String ANY = "Any message";
    public static final String CONTAINS = "JSON contains text";
    public static final String KEY_EQUALS = "Key equals";
    public static final String KEY_CONTAINS = "Key contains";
    public static final String REGEX = "JSON matches regex (find)";
    public static final String JSON_PATH = "JSONPath (optionally equals value)";
    /** Expression = expected message JSON; compared semantically with {@link JsonCompare}. */
    public static final String JSON_EQUALS = "JSON equals expected (expression = expected JSON)";

    /**
     * Expression = JSONPath of the trace field (blank = $.traceId), expected = trace-id (or a whole Jaeger/W3C value).
     * Matches when the field or the uber-trace-id/traceparent header carries the same 128-bit trace-id, so a message
     * that continues the trace (new span-id) is found.
     */
    public static final String TRACE_ID = "Same trace-id (Jaeger/W3C; expression = JSONPath of the trace field)";

    public static final String[] TYPES = {CONTAINS, KEY_EQUALS, KEY_CONTAINS, REGEX, JSON_PATH, JSON_EQUALS, TRACE_ID,
            ANY};

    private static final Configuration JSONPATH_CONF = Configuration.builder()
            .options(Option.SUPPRESS_EXCEPTIONS).build();

    private MessageMatchers() {
    }

    /**
     * @param type one of {@link #TYPES}
     * @param expression text, key, regex or JSONPath depending on the type
     * @param expected for JSONPath: the value the path must evaluate to (blank = path just has to exist)
     * @throws IllegalArgumentException for an invalid regex/JSONPath or unknown type
     */
    public static Predicate<MessageStore.Received> create(String type, String expression, String expected) {
        String expr = expression == null ? "" : expression;
        String exp = expected == null ? "" : expected.trim();
        String t = type == null || type.isBlank() ? CONTAINS : type;
        switch (t) {
            case ANY:
                return r -> true;
            case CONTAINS:
                requireExpression(t, expr);
                return r -> r.json() != null && r.json().contains(expr);
            case KEY_EQUALS:
                requireExpression(t, expr);
                return r -> expr.equals(r.key());
            case KEY_CONTAINS:
                requireExpression(t, expr);
                return r -> r.key() != null && r.key().contains(expr);
            case REGEX:
                requireExpression(t, expr);
                Pattern p = Pattern.compile(expr);
                return r -> r.json() != null && p.matcher(r.json()).find();
            case JSON_PATH:
                requireExpression(t, expr);
                JsonPath path = JsonPath.compile(expr);
                return r -> matchesPath(path, r.json(), exp);
            case TRACE_ID:
                if (exp.isEmpty()) {
                    throw new IllegalArgumentException("Expected trace-id is empty (match type: " + t + ")");
                }
                JsonPath tracePath = JsonPath.compile(expr.isBlank() ? "$.traceId" : expr.trim());
                return r -> TraceContext.sameTrace(exp, readString(tracePath, r.json()), r.headers());
            case JSON_EQUALS:
                requireExpression(t, expr);
                JsonElement wanted;
                try {
                    wanted = JsonParser.parseString(expr);
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException("Expected JSON is not valid: " + e.getMessage(), e);
                }
                return r -> {
                    if (r.json() == null) {
                        return false;
                    }
                    try {
                        return JsonCompare.differences(wanted, JsonParser.parseString(r.json()), 1).isEmpty();
                    } catch (RuntimeException e) {
                        return false;
                    }
                };
            default:
                throw new IllegalArgumentException("Unknown match type: " + t);
        }
    }

    private static void requireExpression(String type, String expr) {
        if (expr.isEmpty()) {
            throw new IllegalArgumentException("Match expression is empty (match type: " + type + ")");
        }
    }

    private static String readString(JsonPath path, String json) {
        if (json == null) {
            return null;
        }
        try {
            Object v = JsonPath.using(JSONPATH_CONF).parse(json).read(path);
            return v == null || v instanceof Collection ? null : String.valueOf(v);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static boolean matchesPath(JsonPath path, String json, String expected) {
        if (json == null) {
            return false;
        }
        Object value;
        try {
            value = JsonPath.using(JSONPATH_CONF).parse(json).read(path);
        } catch (RuntimeException e) {
            return false;
        }
        if (value == null) {
            return false;
        }
        if (value instanceof Collection) {
            Collection<?> c = (Collection<?>) value;
            if (expected.isEmpty()) {
                return !c.isEmpty();
            }
            for (Object o : c) {
                if (expected.equals(String.valueOf(o))) {
                    return true;
                }
            }
            return false;
        }
        return expected.isEmpty() || expected.equals(String.valueOf(value));
    }
}
