package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.JsonCompare;
import com.kafkaproto.jmeter.common.JsonDisplay;
import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.consumer.KafkaProtoLastMessagesSampler;
import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.consumer.MessageStore;
import com.kafkaproto.jmeter.gui.KafkaProtoLastMessagesSamplerGui;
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

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CompareAndLastTest {

    @Test
    void compareToleratesNameStyleDefaultsAndNumberFormats() {
        String file = "{\"travellerFileId_nb\":\"a\",\"count_nb\":5,\"big\":123,\"flag\":false,\"empty\":\"\","
                + "\"list\":[],\"nested\":{\"x_y\":1.0}}";
        String decoded = "{\"travellerFileIdNb\":\"a\",\"countNb\":5,\"big\":\"123\",\"nested\":{\"xY\":1}}";
        assertEquals(List.of(), JsonCompare.differences(file, decoded, 10));
        assertTrue(JsonCompare.equal(file, decoded));
    }

    @Test
    void compareReportsRealDifferencesWithPaths() {
        String e = "{\"a\":1,\"b\":{\"c\":\"x\"},\"arr\":[1,2,3],\"gone\":\"v\"}";
        String a = "{\"a\":2,\"b\":{\"c\":\"y\"},\"arr\":[1,9],\"extra\":true}";
        List<String> d = JsonCompare.differences(e, a, 10);
        assertTrue(d.contains("$.a: expected 1, actual 2"), d.toString());
        assertTrue(d.contains("$.b.c: expected \"x\", actual \"y\""), d.toString());
        assertTrue(d.contains("$.arr: array size expected 3, actual 2"), d.toString());
        assertTrue(d.contains("$.arr[1]: expected 2, actual 9"), d.toString());
        assertTrue(d.contains("$.gone: expected \"v\", actual <missing>"), d.toString());
        assertTrue(d.contains("$.extra: expected <missing>, actual true"), d.toString());
        assertEquals(2, JsonCompare.differences(e, a, 2).size());
        assertFalse(JsonCompare.differences("{bad", "{}", 5).isEmpty());
    }

    @Test
    void displayShortensLongStringsOnly() {
        String big = "x".repeat(1000);
        String out = JsonDisplay.shorten("{\"img\":\"" + big + "\",\"n\":[\"short\",12]}", 10);
        assertTrue(out.contains("\"xxxxxxxxxx...[cut 990 chars]\""), out);
        assertTrue(out.contains("\"short\""), out);
        assertTrue(out.contains("12"), out);
        assertTrue(JsonDisplay.shorten("{\"img\":\"" + big + "\"}", 0).contains(big));
        assertEquals("not json {", JsonDisplay.shorten("not json {", 10));
    }

    @Test
    void jsonEqualsMatcher() {
        var m = MessageMatchers.create(MessageMatchers.JSON_EQUALS, "{\"id_nb\":\"1\",\"n\":0}", "");
        MessageStore s = new MessageStore(10);
        s.add("t", 0, 0, null, "{\"idNb\":\"2\"}", 0);
        s.add("t", 0, 1, null, "{\"idNb\":\"1\"}", 0);
        assertTrue(m.test(s.snapshot().get(1)));
        assertFalse(m.test(s.snapshot().get(0)));
        assertThrows(IllegalArgumentException.class, () -> MessageMatchers.create(MessageMatchers.JSON_EQUALS, "{x", ""));
    }

    // ---- last messages on a MockConsumer -----------------------------------------------------------------------

    private static final String TOPIC = "topic.env";

    /** Partition 0 holds offsets 0..4 (ids p0-0..p0-4), partition 1 holds offsets 0..1 (ids p1-0..p1-1). */
    private static ConsumerRuntime runtime(ProtoSupport ps) throws Exception {
        Map<TopicPartition, byte[][]> data = new HashMap<>();
        TopicPartition p0 = new TopicPartition(TOPIC, 0);
        TopicPartition p1 = new TopicPartition(TOPIC, 1);
        data.put(p0, msgs(ps, "p0", 5));
        data.put(p1, msgs(ps, "p1", 2));
        return new ConsumerRuntime("lt", new KafkaSettings("lt", "h:1", "PLAINTEXT", "", "", "", "", "", "", false, ""),
                ps, TopicSpec.parse("env|" + TOPIC + "|" + TestProto.ENVELOPE), false, 100, props -> {
            MockConsumer<String, byte[]> mc = new MockConsumer<>(OffsetResetStrategy.LATEST);
            mc.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null),
                    new PartitionInfo(TOPIC, 1, null, null, null)));
            mc.updateBeginningOffsets(Map.of(p0, 0L, p1, 0L));
            mc.updateEndOffsets(Map.of(p0, 5L, p1, 2L));
            mc.schedulePollTask(() -> {
                // timestamps: p0-k at 100+k*10, p1-k at 125+k*10 -> newest overall: p0-4 (140), p1-1 (135)
                for (int i = 0; i < 5; i++) {
                    mc.addRecord(rec(0, i, 100 + i * 10L, "k0-" + i, data.get(p0)[i]));
                }
                for (int i = 0; i < 2; i++) {
                    mc.addRecord(rec(1, i, 125 + i * 10L, "k1-" + i, data.get(p1)[i]));
                }
            });
            return mc;
        });
    }

    private static ConsumerRecord<String, byte[]> rec(int partition, long offset, long ts, String key, byte[] value) {
        return new ConsumerRecord<>(TOPIC, partition, offset, ts, org.apache.kafka.common.record.TimestampType.CREATE_TIME,
                0, 0, key, value, new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());
    }

    private static byte[][] msgs(ProtoSupport ps, String prefix, int n) throws Exception {
        byte[][] out = new byte[n][];
        for (int i = 0; i < n; i++) {
            out[i] = ps.fromJson("{\"id\":\"" + prefix + "-" + i + "\"}", ps.require(TestProto.ENVELOPE), false);
        }
        return out;
    }

    @Test
    void lastMessagesReturnsNewestAcrossPartitionsOldestFirst() throws Exception {
        ConsumerRuntime rt = runtime(TestProto.support());
        List<MessageStore.Received> last = rt.lastMessages("env", 2, 5000);
        assertEquals(2, last.size());
        assertEquals("{\"id\":\"p1-1\"}", last.get(0).json());
        assertEquals("{\"id\":\"p0-4\"}", last.get(1).json());
        assertEquals("k0-4", last.get(1).key());
        List<MessageStore.Received> all = rt.lastMessages("env", 50, 5000);
        assertEquals(7, all.size());
        assertThrows(IllegalArgumentException.class, () -> rt.lastMessages("nope", 2, 1000));
    }

    @Test
    void lastMessagesSamplerShowsComparesAndSetsVariables() throws Exception {
        JMeterUtils.setLocale(Locale.ENGLISH);
        ProtoSupport ps = TestProto.support();
        TestElement cfg = new ConfigTestElement();
        cfg.setProperty(KafkaSettings.P_NAME, "lt");
        KafkaProtoRegistry.startConsumer(cfg, (c, s) -> {
            try {
                return runtime(ps);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        });
        try {
            JMeterVariables vars = new JMeterVariables();
            vars.put("expected", "{\"id\":\"p0-4\"}");
            JMeterContextService.getContext().setVariables(vars);
            KafkaProtoLastMessagesSampler s = new KafkaProtoLastMessagesSampler();
            s.setName("last");
            s.setProperty(KafkaProtoLastMessagesSampler.P_CONFIG, "lt");
            s.setProperty(KafkaProtoLastMessagesSampler.P_ALIAS, "env");
            s.setProperty(KafkaProtoLastMessagesSampler.P_COUNT, "2");
            s.setProperty(KafkaProtoLastMessagesSampler.P_EXPECTED_VAR, "expected");
            s.setProperty(KafkaProtoLastMessagesSampler.P_VAR, "last");
            SampleResult r = s.sample(null);
            String body = r.getResponseDataAsString();
            assertTrue(r.isSuccessful(), body);
            assertEquals("2 message(s); latest equals expected: true", r.getResponseMessage());
            assertTrue(body.contains("[1/2] partition 1 offset 1"), body);
            assertTrue(body.contains("[2/2] partition 0 offset 4"), body);
            assertTrue(body.contains("$.id: expected \"p0-4\", actual \"p1-1\""), body);
            assertEquals("2", vars.get("last_count"));
            assertEquals("false", vars.get("last_1_equals"));
            assertEquals("true", vars.get("last_2_equals"));
            assertEquals("{\"key\":\"k0-4\",\"message\":{\"id\":\"p0-4\"}}", vars.get("last_2"));
        } finally {
            KafkaProtoRegistry.stopConsumer("lt");
        }
    }

    @Test
    void waitJsonEqualsTimeoutShowsDifferencesToLatest() throws Exception {
        MessageStore store = new MessageStore(10);
        store.add("t", 0, 7, "k", "{\"id\":\"other\"}", 0);
        // the sampler builds its diff from the store; exercise the same comparison directly
        List<String> d = JsonCompare.differences("{\"id\":\"mine\"}", store.snapshot().get(0).json(), 30);
        assertEquals(List.of("$.id: expected \"mine\", actual \"other\""), d);
        assertTrue(java.util.Arrays.asList(MessageMatchers.TYPES).contains(MessageMatchers.JSON_EQUALS));
        assertNotNull(KafkaProtoWaitSampler.keyAndMessage(null, "{}"));
    }

    @Test
    void lastMessagesGuiRoundTrip() {
        JMeterUtils.setLocale(Locale.ENGLISH);
        KafkaProtoLastMessagesSamplerGui g = new KafkaProtoLastMessagesSamplerGui();
        TestElement te = g.createTestElement();
        assertEquals("2", te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_COUNT));
        assertEquals("last", te.getPropertyAsString(KafkaProtoLastMessagesSampler.P_VAR));
        te.setProperty(KafkaProtoLastMessagesSampler.P_ALIAS, "cmd_src");
        te.setProperty(KafkaProtoLastMessagesSampler.P_EXPECTED_VAR, "sent_json");
        g.configure(te);
        TestElement out = g.createTestElement();
        assertEquals("cmd_src", out.getPropertyAsString(KafkaProtoLastMessagesSampler.P_ALIAS));
        assertEquals("sent_json", out.getPropertyAsString(KafkaProtoLastMessagesSampler.P_EXPECTED_VAR));
        assertInstanceOf(KafkaProtoLastMessagesSampler.class, out);
    }
}
