package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.common.TraceContext;
import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.consumer.MessageStore;
import com.kafkaproto.jmeter.gui.KafkaProtoProducerSamplerGui;
import com.kafkaproto.jmeter.producer.KafkaProtoProducerSampler;
import com.kafkaproto.jmeter.producer.ProducerRuntime;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;
import org.apache.jmeter.util.JMeterUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

class TraceTest {

    private static final String T = "4bf92f3577b34da6a3ce929d0e0e4736";

    @Test
    void parsesJaegerAndW3c() {
        assertEquals(T, TraceContext.traceIdOf(T + ":00f067aa0ba902b7:6e0c63257de34c92:1"));
        assertEquals("6e0c63257de34c92", TraceContext.parentSpanIdOf(T + ":00f067aa0ba902b7:6e0c63257de34c92:1"));
        assertEquals(T, TraceContext.traceIdOf("00-" + T.toUpperCase() + "-00f067aa0ba902b7-01"));
        assertEquals("00f067aa0ba902b7", TraceContext.spanIdOf("00-" + T + "-00f067aa0ba902b7-01"));
        // Jaeger 64-bit trace-id and URL-encoded colons
        assertEquals("0000000000000000a3ce929d0e0e4736", TraceContext.traceIdOf("a3ce929d0e0e4736%3Aabc%3A0%3A1"));
        // plain values are compared as they are
        assertEquals("20261117202809030", TraceContext.traceIdOf(" 20261117202809030 "));
        assertFalse(TraceContext.isContext("20261117202809030"));
        assertEquals("", TraceContext.traceIdOf(null));
    }

    @Test
    void generatedIdsAreValid() {
        String t = TraceContext.newTraceId();
        String s = TraceContext.newSpanId();
        assertTrue(t.matches("[0-9a-f]{32}"), t);
        assertTrue(s.matches("[0-9a-f]{16}"), s);
        assertNotEquals(t, TraceContext.newTraceId());
        assertEquals(t, TraceContext.traceIdOf(TraceContext.uber(t, s)));
        assertEquals(t, TraceContext.traceIdOf(TraceContext.traceparent(t, s)));
        assertEquals("0", TraceContext.parentSpanIdOf(TraceContext.uber(t, s)));
    }

    @Test
    void sameTraceInFieldOrHeader() {
        String sent = TraceContext.uber(T, "00f067aa0ba902b7");
        // the bridge continues the trace: new span, our span as parent
        assertTrue(TraceContext.sameTrace(sent, T + ":5b3ddc443f1bd3a5:00f067aa0ba902b7:1", null));
        assertTrue(TraceContext.sameTrace(T, "x", Map.of("traceparent", "00-" + T + "-5b3ddc443f1bd3a5-01")));
        // the bridge starts a new trace (what was seen on dest before)
        assertFalse(TraceContext.sameTrace(sent, "af8d9a8e733e93f5a6151458ebae1837:5b3ddc443f1bd3a5:0:1",
                Map.of("uber-trace-id", "af8d9a8e733e93f5a6151458ebae1837:5b3ddc443f1bd3a5:0:1")));
        assertFalse(TraceContext.sameTrace("", "", null));
    }

    @Test
    void traceIdMatcher() {
        Predicate<MessageStore.Received> m = MessageMatchers.create(MessageMatchers.TRACE_ID, "", T);
        MessageStore store = new MessageStore(10);
        store.add("t", 0, 1, null, "{\"traceId\":\"" + T + ":aaaa:bbbb:1\"}", 0);
        store.add("t", 0, 2, null, "{\"traceId\":\"other\"}", 0, Map.of("uber-trace-id", T + ":cc:dd:1"));
        store.add("t", 0, 3, null, "{\"traceId\":\"other\"}", 0);
        List<MessageStore.Received> all = store.snapshot();
        assertTrue(m.test(all.get(0)));
        assertTrue(m.test(all.get(1)));
        assertFalse(m.test(all.get(2)));
        assertTrue(MessageMatchers.create(MessageMatchers.TRACE_ID, "$.dot.trace", T)
                .test(rec("{\"dot\":{\"trace\":\"00-" + T + "-00f067aa0ba902b7-01\"}}")));
        assertThrows(IllegalArgumentException.class, () -> MessageMatchers.create(MessageMatchers.TRACE_ID, "", " "));
    }

    private static MessageStore.Received rec(String json) {
        MessageStore s = new MessageStore(1);
        s.add("t", 0, 0, null, json, 0);
        return s.snapshot().get(0);
    }

    @Test
    void parsesHeaderLines() {
        Map<String, String> h = KafkaProtoProducerSampler.parseHeaders(
                "# comment\nuber-trace-id: " + T + ":00f067aa0ba902b7:0:1\r\n\ntraceparent:   \n x-a : b:c ");
        assertEquals(Map.of("uber-trace-id", T + ":00f067aa0ba902b7:0:1", "x-a", "b:c"), h);
        assertEquals(List.of("uber-trace-id", "x-a"), List.copyOf(h.keySet()));
        assertThrows(IllegalArgumentException.class, () -> KafkaProtoProducerSampler.parseHeaders("no colon"));
        assertThrows(IllegalArgumentException.class, () -> KafkaProtoProducerSampler.parseHeaders(": v"));
    }

    @Test
    void producerSendsHeaders() throws Exception {
        ProtoSupport ps = TestProto.support();
        MockProducer<String, byte[]> mock = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        ProducerRuntime rt = new ProducerRuntime("t",
                new KafkaSettings("t", "h:1", "PLAINTEXT", "", "", "", "", "", "", false, ""), ps,
                TopicSpec.parse("pay|topic.pay|" + TestProto.PAYLOAD), "all", false, props -> mock);
        rt.send("pay", null, "{\"name\":\"z\"}", KafkaProtoProducerSampler.parseHeaders("uber-trace-id: abc:1:0:1"), 5000);
        assertEquals("abc:1:0:1", new String(mock.history().get(0).headers().lastHeader("uber-trace-id").value(),
                StandardCharsets.UTF_8));
        rt.close();
    }

    @Test
    void producerGuiKeepsHeaders() {
        JMeterUtils.setLocale(Locale.ENGLISH);
        KafkaProtoProducerSamplerGui g = new KafkaProtoProducerSamplerGui();
        TestElement te = g.createTestElement();
        te.setProperty(KafkaProtoProducerSampler.P_HEADERS, "traceparent: ${ctx}");
        g.configure(te);
        assertEquals("traceparent: ${ctx}",
                g.createTestElement().getPropertyAsString(KafkaProtoProducerSampler.P_HEADERS));
        g.clearGui();
        assertEquals("", g.createTestElement().getPropertyAsString(KafkaProtoProducerSampler.P_HEADERS));
    }

    /** Wait sampler on a MockConsumer: finds the message that continues the trace, exposes its headers. */
    @Test
    void waitSamplerFindsContinuedTrace() throws Exception {
        JMeterUtils.setLocale(Locale.ENGLISH);
        ProtoSupport ps = TestProto.support();
        String other = "af8d9a8e733e93f5a6151458ebae1837:5b3ddc443f1bd3a5:0:1";
        String cont = T + ":5b3ddc443f1bd3a5:00f067aa0ba902b7:1";
        byte[] m1 = ps.fromJson("{\"id\":\"" + other + "\"}", ps.require(TestProto.ENVELOPE), false);
        byte[] m2 = ps.fromJson("{\"id\":\"" + cont + "\"}", ps.require(TestProto.ENVELOPE), false);
        TopicPartition tp = new TopicPartition("topic.env", 0);
        TestElement cfg = new ConfigTestElement();
        cfg.setProperty(KafkaSettings.P_NAME, "tr");
        KafkaProtoRegistry.startConsumer(cfg, (c, s) -> {
            ConsumerRuntime rt = new ConsumerRuntime("tr",
                    new KafkaSettings("tr", "h:1", "PLAINTEXT", "", "", "", "", "", "", false, ""), ps,
                    TopicSpec.parse("env|topic.env|" + TestProto.ENVELOPE), false, 100, props -> {
                MockConsumer<String, byte[]> mc = new MockConsumer<>(OffsetResetStrategy.LATEST);
                mc.updatePartitions("topic.env", List.of(new PartitionInfo("topic.env", 0, null, null, null)));
                mc.updateEndOffsets(Map.of(tp, 0L));
                mc.updateBeginningOffsets(Map.of(tp, 0L));
                mc.schedulePollTask(() -> {
                    mc.addRecord(withHeader(0, m1, other));
                    mc.addRecord(withHeader(1, m2, cont));
                });
                return mc;
            });
            rt.start(10_000);
            return rt;
        });
        try {
            JMeterVariables vars = new JMeterVariables();
            JMeterContextService.getContext().setVariables(vars);
            KafkaProtoWaitSampler s = new KafkaProtoWaitSampler();
            s.setName("wait");
            s.setProperty(KafkaProtoWaitSampler.P_CONFIG, "tr");
            s.setProperty(KafkaProtoWaitSampler.P_ALIAS, "env");
            s.setProperty(KafkaProtoWaitSampler.P_MATCH_TYPE, MessageMatchers.TRACE_ID);
            s.setProperty(KafkaProtoWaitSampler.P_EXPRESSION, "$.id");
            s.setProperty(KafkaProtoWaitSampler.P_EXPECTED, TraceContext.uber(T, "00f067aa0ba902b7"));
            s.setProperty(KafkaProtoWaitSampler.P_TIMEOUT, "5");
            s.setProperty(KafkaProtoWaitSampler.P_VAR, "msg");
            SampleResult r = s.sample(null);
            assertTrue(r.isSuccessful(), r.getResponseDataAsString());
            assertTrue(r.getResponseHeaders().contains("offset: 1"), r.getResponseHeaders());
            assertTrue(r.getResponseHeaders().contains("header uber-trace-id: " + cont), r.getResponseHeaders());
            assertEquals("{\"uber-trace-id\":\"" + cont + "\"}", vars.get("msg_headers"));
        } finally {
            KafkaProtoRegistry.stopConsumer("tr");
        }
    }

    private static ConsumerRecord<String, byte[]> withHeader(long offset, byte[] value, String uber) {
        RecordHeaders h = new RecordHeaders();
        h.add("uber-trace-id", uber.getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("topic.env", 0, offset, 0L, TimestampType.CREATE_TIME, -1, -1, null, value, h,
                Optional.empty());
    }
}
