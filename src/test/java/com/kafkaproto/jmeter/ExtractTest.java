package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.consumer.JsonExtract;
import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.gui.KafkaProtoWaitSamplerGui;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;
import org.apache.jmeter.util.JMeterUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ExtractTest {

    @Test
    void extractsObjectAndReturnsRemainder() {
        String json = "{\"header\":{\"id\":\"h1\",\"ts\":5},\"value\":{\"a\":1,\"b\":[1,2]}}";
        JsonExtract.Result r = JsonExtract.extract(json, "$.value");
        assertEquals("{\"a\":1,\"b\":[1,2]}", r.extracted());
        assertEquals("{\"header\":{\"id\":\"h1\",\"ts\":5}}", r.remainder());
        assertEquals("{\"value\":{\"a\":1,\"b\":[1,2]}}", JsonExtract.extract(json, "$.header").remainder());
        assertEquals("5", JsonExtract.extract(json, "$.header.ts").extracted());
        assertEquals("{}", JsonExtract.extract(json, "$").remainder());
    }

    @Test
    void unwrapsJsonHeldInStringField() {
        String json = "{\"id\":\"1\",\"value\":\"{\\\"x\\\":\\\"y\\\",\\\"n\\\":[3]}\",\"plain\":\"abc\","
                + "\"broken\":\"{not json\"}";
        assertEquals("{\"x\":\"y\",\"n\":[3]}", JsonExtract.extract(json, "$.value").extracted());
        assertEquals("abc", JsonExtract.extract(json, "$.plain").extracted());
        assertEquals("{not json", JsonExtract.extract(json, "$.broken").extracted());
    }

    @Test
    void rejectsMissingOrAmbiguousPath() {
        String json = "{\"value\":{\"a\":1},\"list\":[{\"a\":1}]}";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> JsonExtract.extract(json, "$.nope"));
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
        assertTrue(e.getMessage().contains("Top-level fields: [value, list]"), e.getMessage());
        e = assertThrows(IllegalArgumentException.class, () -> JsonExtract.extract(
                "{\"header\":{\"id\":1},\"body\":{\"Value\":{\"x\":1}}}", "$.value"));
        assertTrue(e.getMessage().contains("Fields named 'value': [$.body.Value]"), e.getMessage());
        e = assertThrows(IllegalArgumentException.class, () -> JsonExtract.extract(json, "$.list[*].a"));
        assertTrue(e.getMessage().contains("single node"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> JsonExtract.extract(json, "$.[["));
    }

    /** Wrong path on a real message: sample fails cleanly, message is returned whole and not lost. */
    @Test
    void waitSamplerWithMissingPathFailsCleanlyAndKeepsMessage() throws Exception {
        startMockConsumer();
        try {
            JMeterVariables vars = new JMeterVariables();
            JMeterContextService.getContext().setVariables(vars);
            KafkaProtoWaitSampler s = sampler("$.value");
            SampleResult r = s.sample(null);
            assertFalse(r.isSuccessful());
            assertEquals("EXTRACT_FAILED", r.getResponseCode());
            assertTrue(r.getEndTime() >= r.getStartTime() && r.getStartTime() > 0);
            String body = r.getResponseDataAsString();
            assertTrue(body.contains("Top-level fields: [id, payload]"), body);
            assertTrue(body.contains("\"id\": \"e1\""), body);
            assertTrue(vars.get("msg_full").contains("\"id\":\"e1\""));
            assertNull(vars.get("msg"));
        } finally {
            KafkaProtoRegistry.stopConsumer("xt");
        }
    }

    private static KafkaProtoWaitSampler sampler(String extract) {
        KafkaProtoWaitSampler s = new KafkaProtoWaitSampler();
        s.setName("wait");
        s.setProperty(KafkaProtoWaitSampler.P_CONFIG, "xt");
        s.setProperty(KafkaProtoWaitSampler.P_ALIAS, "env");
        s.setProperty(KafkaProtoWaitSampler.P_MATCH_TYPE, MessageMatchers.ANY);
        s.setProperty(KafkaProtoWaitSampler.P_TIMEOUT, "5");
        s.setProperty(KafkaProtoWaitSampler.P_EXTRACT, extract);
        s.setProperty(KafkaProtoWaitSampler.P_VAR, "msg");
        return s;
    }

    /** Whole sampler on a MockConsumer: response and variable hold only the extracted Any payload. */
    @Test
    void waitSamplerReturnsOnlyExtractedPart() throws Exception {
        startMockConsumer();
        try {
            JMeterVariables vars = new JMeterVariables();
            JMeterContextService.getContext().setVariables(vars);
            SampleResult r = sampler("$.payload").sample(null);
            assertTrue(r.isSuccessful(), r.getResponseDataAsString());
            String body = r.getResponseDataAsString();
            assertTrue(body.contains("\"name\": \"inner\""), body);
            assertFalse(body.contains("e1"), body);
            com.google.gson.JsonObject v = com.google.gson.JsonParser.parseString(vars.get("msg")).getAsJsonObject();
            assertEquals("k1", v.get("key").getAsString());
            assertEquals("inner", v.getAsJsonObject("message").get("name").getAsString());
            assertFalse(vars.get("msg").contains("e1"), vars.get("msg"));
            assertEquals("k1", vars.get("msg_key"));
            assertTrue(vars.get("msg_full").contains("\"id\":\"e1\""), vars.get("msg_full"));
            assertTrue(r.getSamplerData().contains("\nExtract    : $.payload"), r.getSamplerData());
        } finally {
            KafkaProtoRegistry.stopConsumer("xt");
        }
    }

    /** Registers consumer 'xt' with alias 'env' that receives one Envelope{id=e1, payload=Any(Payload)}. */
    private static void startMockConsumer() throws Exception {
        JMeterUtils.setLocale(Locale.ENGLISH);
        ProtoSupport ps = TestProto.support();
        byte[] msg = ps.fromJson("{\"id\":\"e1\",\"payload\":{\"@type\":\"type.googleapis.com/" + TestProto.PAYLOAD
                + "\",\"name\":\"inner\",\"n\":7}}", ps.require(TestProto.ENVELOPE), false);
        TopicPartition tp = new TopicPartition("topic.env", 0);
        TestElement cfg = new ConfigTestElement();
        cfg.setProperty(KafkaSettings.P_NAME, "xt");
        KafkaProtoRegistry.startConsumer(cfg, (c, s) -> {
            ConsumerRuntime rt = new ConsumerRuntime("xt",
                    new KafkaSettings("xt", "h:1", "PLAINTEXT", "", "", "", "", "", "", false, ""), ps,
                    TopicSpec.parse("env|topic.env|" + TestProto.ENVELOPE), false, 100, props -> {
                MockConsumer<String, byte[]> mc = new MockConsumer<>(OffsetResetStrategy.LATEST);
                mc.updatePartitions("topic.env", List.of(new PartitionInfo("topic.env", 0, null, null, null)));
                mc.updateEndOffsets(Map.of(tp, 0L));
                mc.updateBeginningOffsets(Map.of(tp, 0L));
                mc.schedulePollTask(() -> mc.addRecord(new ConsumerRecord<>("topic.env", 0, 0L, "k1", msg)));
                return mc;
            });
            rt.start(10_000);
            return rt;
        });
    }

    @Test
    void keyAndMessageVariableShape() {
        assertEquals("{\"key\":\"k=1\",\"message\":{\"a\":[1,{\"b\":\"<x>\"}]}}",
                KafkaProtoWaitSampler.keyAndMessage("k=1", "{\"a\":[1,{\"b\":\"<x>\"}]}"));
        assertEquals("{\"key\":null,\"message\":\"plain\"}", KafkaProtoWaitSampler.keyAndMessage(null, "plain"));
        assertEquals("{\"key\":\"k\",\"message\":\"{broken\"}", KafkaProtoWaitSampler.keyAndMessage("k", "{broken"));
        assertEquals("{\"key\":\"k\",\"message\":\"5\"}", KafkaProtoWaitSampler.keyAndMessage("k", "5"));
    }

    @Test
    void guiKeepsExtractPath() {
        JMeterUtils.setLocale(Locale.ENGLISH);
        KafkaProtoWaitSamplerGui g = new KafkaProtoWaitSamplerGui();
        TestElement te = g.createTestElement();
        assertEquals("record", te.getPropertyAsString(KafkaProtoWaitSampler.P_VAR));
        te.setProperty(KafkaProtoWaitSampler.P_VAR, "");
        g.configure(te);
        g.clearGui();
        assertEquals("record", g.createTestElement().getPropertyAsString(KafkaProtoWaitSampler.P_VAR));
        te.setProperty(KafkaProtoWaitSampler.P_EXTRACT, "$.value");
        g.configure(te);
        assertEquals("$.value", g.createTestElement().getPropertyAsString(KafkaProtoWaitSampler.P_EXTRACT));
    }
}
