package com.kafkaproto.jmeter.common;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One topic definition: {@code alias|topic|type}. Lines starting with {@code #} and blank lines are ignored.
 * Also accepts {@code topic|type} (alias defaults to the topic name).
 */
public final class TopicSpec {

    private final String alias;
    private final String topic;
    private final String type;

    public TopicSpec(String alias, String topic, String type) {
        this.alias = alias;
        this.topic = topic;
        this.type = type;
    }

    public String alias() {
        return alias;
    }

    public String topic() {
        return topic;
    }

    /** Fully qualified protobuf message type name. */
    public String type() {
        return type;
    }

    @Override
    public String toString() {
        return alias + "|" + topic + "|" + type;
    }

    /** Parses the multi-line text; the result is keyed by alias, in definition order. */
    public static Map<String, TopicSpec> parse(String text) {
        Map<String, TopicSpec> result = new LinkedHashMap<>();
        for (TopicSpec spec : parseList(text)) {
            if (result.put(spec.alias, spec) != null) {
                throw new IllegalArgumentException("Duplicate alias: " + spec.alias);
            }
        }
        return result;
    }

    public static List<TopicSpec> parseList(String text) {
        List<TopicSpec> result = new ArrayList<>();
        if (text == null) {
            return result;
        }
        int lineNo = 0;
        for (String raw : text.split("\\R")) {
            lineNo++;
            String line = raw.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] p = line.split("\\|", -1);
            for (int i = 0; i < p.length; i++) {
                p[i] = p[i].trim();
            }
            String alias;
            String topic;
            String type;
            if (p.length == 3) {
                alias = p[0];
                topic = p[1];
                type = p[2];
            } else if (p.length == 2) {
                topic = p[0];
                type = p[1];
                alias = topic;
            } else {
                throw new IllegalArgumentException("Topic line " + lineNo
                        + ": expected 'alias|topic|type' but got: " + line);
            }
            if (alias.isEmpty() || topic.isEmpty() || type.isEmpty()) {
                throw new IllegalArgumentException("Topic line " + lineNo
                        + ": alias, topic and type must not be empty: " + line);
            }
            result.add(new TopicSpec(alias, topic, type));
        }
        return result;
    }
}
