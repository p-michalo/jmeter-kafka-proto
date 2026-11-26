package com.kafkaproto.jmeter.common;

/** The header block of the Request tab: which topic a sampler sends to / reads from. */
public final class SamplerInfo {

    public static final String SEND = "SEND TO";
    public static final String RECEIVE = "RECEIVE FROM";

    private static final String LINE = "==================================================";

    private SamplerInfo() {
    }

    /**
     * E.g.
     * <pre>
     * ===== SEND TO =====
     * Topic : dev.app1.Command
     * Alias : cmd_src
     * Type  : eu.example.Command
     * Kafka : app1SiteA (host:443)
     * ===================
     * </pre>
     */
    public static String topicBlock(String direction, TopicSpec spec, String config, String bootstrap) {
        return header(direction)
                + "Topic : " + spec.topic() + "\n"
                + "Alias : " + spec.alias() + "\n"
                + "Type  : " + spec.type() + "\n"
                + "Kafka : " + config + (bootstrap == null || bootstrap.isBlank() ? "" : " (" + bootstrap + ")") + "\n"
                + LINE + "\n\n";
    }

    /** Block for a topic that could not be resolved (config failed or alias unknown). */
    public static String unresolvedBlock(String direction, String alias, String config, String reason) {
        return header(direction)
                + "Topic : ? (not resolved: " + reason + ")\n"
                + "Alias : " + alias + "\n"
                + "Kafka : " + config + "\n"
                + LINE + "\n\n";
    }

    private static String header(String direction) {
        String t = "== " + direction + " ";
        StringBuilder sb = new StringBuilder(t);
        while (sb.length() < LINE.length()) {
            sb.append('=');
        }
        return sb.append('\n').toString();
    }
}
