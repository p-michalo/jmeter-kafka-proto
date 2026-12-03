package com.kafkaproto.jmeter.common;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.jmeter.util.JMeterUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logging of the plugin in jmeter.log.
 * <ul>
 * <li>The Kafka client logs (logger {@code org.apache.kafka}: the full ConsumerConfig / ProducerConfig dump for every
 * client, app info, offsets, metrics) are set to {@code WARN} when the first client of a test is created, so jmeter.log
 * keeps one line per connect / disconnect written by the plugin. JMeter property {@value #P_CLIENT_LEVEL}: another
 * level ({@code INFO}, {@code DEBUG}) or {@code keep} (leave {@code bin/log4j2.xml} as it is).</li>
 * <li>Every message read from a topic is logged at once (logger {@value #RECEIVED_LOGGER}, level INFO): alias, topic,
 * partition/offset, key, traceId and the JSON, cut to {@value #P_RECEIVED_CHARS} characters (default
 * {@value #DEFAULT_RECEIVED_CHARS}; 0 = no JSON, -1 = all of it). A large message (JSON longer than
 * {@value #P_LARGE_LIMIT}, default {@value #DEFAULT_LARGE_LIMIT}) is always cut to {@value #P_LARGE_CHARS}
 * characters (default {@value #DEFAULT_LARGE_CHARS}).</li>
 * </ul>
 */
public final class KafkaLogging {
    public static final String P_CLIENT_LEVEL = "kafkaproto.kafkaClientLogLevel";
    public static final String P_RECEIVED_CHARS = "kafkaproto.log.receivedChars";
    public static final String RECEIVED_LOGGER = "com.kafkaproto.jmeter.received";
    public static final int DEFAULT_RECEIVED_CHARS = 1000;
    public static final String P_LARGE_LIMIT = "kafkaproto.log.largeMessageLimit";
    public static final String P_LARGE_CHARS = "kafkaproto.log.largeMessageChars";
    public static final int DEFAULT_LARGE_LIMIT = 524288;
    public static final int DEFAULT_LARGE_CHARS = 500;
    static final String KAFKA_LOGGER = "org.apache.kafka";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaLogging.class);
    private static final Logger RECEIVED = LoggerFactory.getLogger(RECEIVED_LOGGER);
    private static final Pattern TRACE = Pattern.compile("\"traceId\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern NEWLINES = Pattern.compile("\\s*\\R\\s*");
    private static String applied;

    private KafkaLogging() {
    }

    /** Sets the level of the Kafka client logs (once per level; see the class comment). */
    public static synchronized void quietKafkaClients() {
        String level = prop(P_CLIENT_LEVEL, "WARN").trim().toUpperCase();
        if (level.isEmpty() || "KEEP".equals(level) || level.equals(applied)) {
            return;
        }
        applied = level;
        try {
            Class<?> levelClass = Class.forName("org.apache.logging.log4j.Level");
            Object lv = levelClass.getMethod("getLevel", String.class).invoke(null, level);
            if (lv == null) {
                LOG.warn("{}={}: not a log level (OFF, ERROR, WARN, INFO, DEBUG, TRACE or keep)", P_CLIENT_LEVEL, level);
                return;
            }
            Class.forName("org.apache.logging.log4j.core.config.Configurator")
                    .getMethod("setLevel", String.class, levelClass).invoke(null, KAFKA_LOGGER, lv);
            LOG.info("Kafka client logs ({}) at {} (JMeter property {}: another level, or keep)", KAFKA_LOGGER, level,
                    P_CLIENT_LEVEL);
        } catch (ReflectiveOperationException | LinkageError e) {
            LOG.warn("Cannot set the level of the Kafka client logs (log4j2 core not found): {}", e.toString());
        }
    }

    /** Logs a message read from a topic (logger {@value #RECEIVED_LOGGER}). */
    public static void received(String alias, String topic, int partition, long offset, String key, String json) {
        if (RECEIVED.isInfoEnabled()) {
            RECEIVED.info(describe(alias, topic, partition, offset, key, json, maxChars(json == null ? 0 : json.length(),
                    intProp(P_RECEIVED_CHARS, DEFAULT_RECEIVED_CHARS), intProp(P_LARGE_LIMIT, DEFAULT_LARGE_LIMIT),
                    intProp(P_LARGE_CHARS, DEFAULT_LARGE_CHARS))));
        }
    }

    /** Characters of the JSON to log: a large message is cut to largeChars, whatever receivedChars says. */
    static int maxChars(int length, int receivedChars, int largeLimit, int largeChars) {
        if (length > largeLimit) {
            return receivedChars < 0 ? largeChars : Math.min(receivedChars, largeChars);
        }
        return receivedChars;
    }

    /** One line: {@code [alias] received topic p/offset key=.. traceId=.. (n chars) json}. */
    static String describe(String alias, String topic, int partition, long offset, String key, String json,
                           int maxChars) {
        StringBuilder sb = new StringBuilder("[").append(alias).append("] received ").append(topic).append(' ')
                .append(partition).append('/').append(offset).append(" key=").append(key);
        String text = json == null ? "null" : json;
        Matcher m = TRACE.matcher(text);
        if (m.find()) {
            sb.append(" traceId=").append(m.group(1));
        }
        sb.append(" (").append(text.length()).append(" chars)");
        if (maxChars != 0) {
            boolean cut = maxChars > 0 && text.length() > maxChars;
            sb.append(' ').append(NEWLINES.matcher(cut ? text.substring(0, maxChars) : text).replaceAll(" "));
            if (cut) {
                sb.append(" ...");
            }
        }
        return sb.toString();
    }

    private static String prop(String name, String def) {
        try {
            String v = JMeterUtils.getProperty(name);
            return v == null ? def : v;
        } catch (RuntimeException e) {   // no JMeter properties (unit tests)
            return def;
        }
    }

    private static int intProp(String name, int def) {
        try {
            return Integer.parseInt(prop(name, String.valueOf(def)).trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
