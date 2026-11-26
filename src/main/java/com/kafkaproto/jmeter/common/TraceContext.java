package com.kafkaproto.jmeter.common;

import java.security.SecureRandom;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Trace context in the formats used by Jaeger and OpenTelemetry, so a test can start a trace and later find the
 * messages that continue it (same 128-bit trace-id, new span-id).
 * <ul>
 * <li>Jaeger {@code uber-trace-id}: {@code {trace-id}:{span-id}:{parent-span-id}:{flags}}, e.g.
 * {@code 4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7:0:1}</li>
 * <li>W3C {@code traceparent}: {@code {version}-{trace-id}-{parent-id}-{trace-flags}}, e.g.
 * {@code 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01}</li>
 * </ul>
 * Usable from JSR223/__groovy: {@code com.kafkaproto.jmeter.common.TraceContext.newTraceId()}.
 */
public final class TraceContext {

    public static final String UBER_HEADER = "uber-trace-id";
    public static final String W3C_HEADER = "traceparent";

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Pattern W3C = Pattern.compile(
            "^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$", Pattern.CASE_INSENSITIVE);
    private static final Pattern UBER = Pattern.compile(
            "^([0-9a-f]{1,32}):([0-9a-f]{1,16}):([0-9a-f]{1,16}):([0-9a-f]{1,2})$", Pattern.CASE_INSENSITIVE);

    private TraceContext() {
    }

    /** Random 128-bit trace-id, 32 lower-case hex characters (never all zeros). */
    public static String newTraceId() {
        return randomHex(16);
    }

    /** Random 64-bit span-id, 16 lower-case hex characters (never all zeros). */
    public static String newSpanId() {
        return randomHex(8);
    }

    /** Jaeger value {@code trace:span:0:1} (root span, sampled). */
    public static String uber(String traceId, String spanId) {
        return traceId + ":" + spanId + ":0:1";
    }

    /** W3C value {@code 00-trace-span-01} (sampled). */
    public static String traceparent(String traceId, String spanId) {
        return "00-" + traceId + "-" + spanId + "-01";
    }

    /**
     * The trace-id of a Jaeger or W3C value (lower case, Jaeger ids padded to 32 characters); any other non-empty
     * value is returned trimmed, so plain ids (e.g. a timestamp) are compared as they are.
     */
    public static String traceIdOf(String value) {
        Parsed p = parse(value);
        return p != null ? p.traceId : value == null ? "" : value.trim();
    }

    /** The span-id of a Jaeger or W3C value, or "" for any other value. */
    public static String spanIdOf(String value) {
        Parsed p = parse(value);
        return p == null ? "" : p.spanId;
    }

    /** The parent-span-id of a Jaeger value ("0" = root span), or "" for W3C and any other value. */
    public static String parentSpanIdOf(String value) {
        Parsed p = parse(value);
        return p == null ? "" : p.parentId;
    }

    /** True if the value is a Jaeger or W3C trace context. */
    public static boolean isContext(String value) {
        return parse(value) != null;
    }

    /**
     * True if the value, or the {@code uber-trace-id}/{@code traceparent} header, carries the expected trace-id.
     *
     * @param expected a trace-id or a whole Jaeger/W3C value; blank never matches
     */
    public static boolean sameTrace(String expected, String value, Map<String, String> headers) {
        String want = traceIdOf(expected);
        if (want.isEmpty()) {
            return false;
        }
        if (want.equalsIgnoreCase(traceIdOf(value))) {
            return true;
        }
        if (headers != null) {
            for (String h : new String[] {UBER_HEADER, W3C_HEADER}) {
                String v = headers.get(h);
                if (v != null && want.equalsIgnoreCase(traceIdOf(v))) {
                    return true;
                }
            }
        }
        return false;
    }

    /** E.g. {@code trace=4bf9... span=00f0... parent=0} or {@code plain value 20261117} for a non-context value. */
    public static String describe(String value) {
        Parsed p = parse(value);
        if (p == null) {
            return "not a Jaeger/W3C context: '" + value + "'";
        }
        return "trace=" + p.traceId + " span=" + p.spanId + (p.parentId.isEmpty() ? "" : " parent=" + p.parentId);
    }

    private static Parsed parse(String value) {
        if (value == null) {
            return null;
        }
        String v = value.trim().replace("%3A", ":").replace("%3a", ":");
        Matcher m = W3C.matcher(v);
        if (m.matches()) {
            return new Parsed(m.group(2).toLowerCase(Locale.ROOT), m.group(3).toLowerCase(Locale.ROOT), "");
        }
        m = UBER.matcher(v);
        if (m.matches()) {
            return new Parsed(pad(m.group(1), 32), m.group(2).toLowerCase(Locale.ROOT),
                    m.group(3).toLowerCase(Locale.ROOT));
        }
        return null;
    }

    private static String pad(String hex, int len) {
        StringBuilder sb = new StringBuilder(len);
        for (int i = hex.length(); i < len; i++) {
            sb.append('0');
        }
        return sb.append(hex.toLowerCase(Locale.ROOT)).toString();
    }

    private static String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        StringBuilder sb;
        do {
            RANDOM.nextBytes(b);
            sb = new StringBuilder(bytes * 2);
            for (byte x : b) {
                sb.append(Character.forDigit((x >> 4) & 0xf, 16)).append(Character.forDigit(x & 0xf, 16));
            }
        } while (sb.toString().matches("0+"));
        return sb.toString();
    }

    private static final class Parsed {
        final String traceId;
        final String spanId;
        final String parentId;

        Parsed(String traceId, String spanId, String parentId) {
            this.traceId = traceId;
            this.spanId = spanId;
            this.parentId = parentId;
        }
    }
}
