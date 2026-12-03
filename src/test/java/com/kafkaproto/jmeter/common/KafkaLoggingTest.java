package com.kafkaproto.jmeter.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.Test;

class KafkaLoggingTest {

    @Test
    void receivedLineHasTraceIdAndCutJson() {
        String json = "{\n  \"traceId\": \"abc:1:0:1\",\n  \"body\": \"" + "x".repeat(50) + "\"\n}";
        String line = KafkaLogging.describe("notif_dst", "t.Notification", 0, 42, "k1", json, 20);
        assertTrue(line.startsWith("[notif_dst] received t.Notification 0/42 key=k1 traceId=abc:1:0:1 ("
                + json.length() + " chars) {"), line);
        assertTrue(line.endsWith(" ..."), line);
        assertTrue(!line.contains("\n"), "one line");
    }

    @Test
    void receivedLineWithoutJsonOrWhole() {
        assertEquals("[a] received t 1/2 key=null (4 chars)", KafkaLogging.describe("a", "t", 1, 2, null, "null", 0));
        assertEquals("[a] received t 1/2 key=k (7 chars) {\"x\":1}",
                KafkaLogging.describe("a", "t", 1, 2, "k", "{\"x\":1}", -1));
    }

    @Test
    void largeMessageCutTo500() {
        assertEquals(1000, KafkaLogging.maxChars(600_000 - 100_000, 1000, 524288, 500));
        assertEquals(500, KafkaLogging.maxChars(600_000, 1000, 524288, 500));
        assertEquals(500, KafkaLogging.maxChars(10_485_760, -1, 524288, 500));
        assertEquals(0, KafkaLogging.maxChars(10_485_760, 0, 524288, 500));
        String big = "{\"traceId\":\"t1\",\"body\":\"" + "x".repeat(600_000) + "\"}";
        String line = KafkaLogging.describe("a", "t", 0, 1, "k", big, KafkaLogging.maxChars(big.length(), 1000, 524288, 500));
        assertTrue(line.length() < 700, "line length " + line.length());
    }

    @Test
    void kafkaClientLogsSetToWarn() throws Exception {
        Class<?> cfg;
        try {
            cfg = Class.forName("org.apache.logging.log4j.core.LoggerContext");
        } catch (ClassNotFoundException e) {
            cfg = null;
        }
        assumeTrue(cfg != null, "log4j2 core not on the test classpath");
        KafkaLogging.quietKafkaClients();
        Object logger = Class.forName("org.apache.logging.log4j.LogManager").getMethod("getLogger", String.class)
                .invoke(null, "org.apache.kafka.clients.consumer.ConsumerConfig");
        Object level = logger.getClass().getMethod("getLevel").invoke(logger);
        assertEquals("WARN", level.toString());
    }
}
