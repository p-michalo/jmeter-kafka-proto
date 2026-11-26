package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.consumer.MessageStore;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CoreTest {

    @Test
    void topicSpecParsing() {
        Map<String, TopicSpec> m = TopicSpec.parse("# c\n\ntx|topic.a|pkg.A\ntopic.b|pkg.B\n");
        assertEquals(2, m.size());
        assertEquals("topic.a", m.get("tx").topic());
        assertEquals("pkg.B", m.get("topic.b").type());
        assertThrows(IllegalArgumentException.class, () -> TopicSpec.parse("a|b"+"|c\na|d|e"));
        assertThrows(IllegalArgumentException.class, () -> TopicSpec.parse("only"));
    }

    @Test
    void jsonRoundTripWithAnyIsReadable() throws Exception {
        ProtoSupport ps = TestProto.support();
        String json = "{\"id\":\"78e7f632\",\"payload\":{\"@type\":\"type.googleapis.com/test.pkg.Payload\","
                + "\"name\":\"abc\",\"n\":7}}";
        byte[] bytes = ps.fromJson(json, ps.require(TestProto.ENVELOPE), false);
        String back = ps.toJson(bytes, ps.require(TestProto.ENVELOPE));
        assertTrue(back.contains("\"@type\":\"type.googleapis.com/test.pkg.Payload\""), back);
        assertTrue(back.contains("\"name\":\"abc\"") && back.contains("\"n\":7"), back);
        assertFalse(back.contains("type_url"));
        assertTrue(ProtoSupport.pretty(back).contains("\n  \"id\": \"78e7f632\""));
    }

    @Test
    void topLevelAnyWrapperIsUnwrappedAndUnknownFieldsHandled() throws Exception {
        ProtoSupport ps = TestProto.support();
        byte[] payload = ps.fromJson("{\"name\":\"x\",\"n\":1}", ps.require(TestProto.PAYLOAD), false);
        byte[] wrapped = com.google.protobuf.Any.newBuilder().setTypeUrl("type.googleapis.com/" + TestProto.PAYLOAD)
                .setValue(com.google.protobuf.ByteString.copyFrom(payload)).build().toByteArray();
        assertEquals("{\"name\":\"x\",\"n\":1}", ps.toJson(wrapped, ps.require(TestProto.ENVELOPE)));
        assertThrows(Exception.class, () -> ps.fromJson("{\"zzz\":1}", ps.require(TestProto.PAYLOAD), false));
        assertEquals(0, ps.fromJson("{\"zzz\":1}", ps.require(TestProto.PAYLOAD), true).length);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ps.require("x.Payloadd"));
        assertNotNull(e.getMessage());
        assertTrue(ProtoSupport.undecodable(new byte[]{1, 2}, "bad").contains("_rawBase64"));
    }

    @Test
    void anyMessageTakesOldestUnconsumedInOrder() throws Exception {
        MessageStore s = new MessageStore(100);
        var any = MessageMatchers.create(MessageMatchers.ANY, "", "");
        s.add("t", 0, 1, "k1", "{\"n\":1}", 1);
        s.add("t", 0, 2, "k2", "{\"n\":2}", 2);
        assertEquals("k1", s.await(any, 300, false, () -> false).found().key()); // peek: not consumed
        assertEquals("k1", s.await(any, 300, true, () -> false).found().key());
        assertEquals("k2", s.await(any, 300, true, () -> false).found().key());
        assertNull(s.await(any, 300, true, () -> false).found()); // store drained -> timeout
        // a message arriving while waiting is returned
        new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException ignored) {
            }
            s.add("t", 0, 3, "k3", "{\"n\":3}", 3);
        }).start();
        assertEquals("k3", s.await(any, 3000, true, () -> false).found().key());
    }

    @Test
    void storeAwaitMatchesConsumesAndTimesOut() throws Exception {
        MessageStore s = new MessageStore(100);
        s.add("t", 0, 1, "k1", "{\"a\":1}", 1);
        s.add("t", 0, 2, "k2", "{\"a\":{\"b\":\"yes\"}}", 2);
        var r = s.await(MessageMatchers.create(MessageMatchers.JSON_PATH, "$.a.b", "yes"), 1000, true, () -> false);
        assertNotNull(r.found());
        assertEquals("k2", r.found().key());
        assertEquals(1, r.checked().size());
        // consumed -> not found again
        var again = s.await(MessageMatchers.create(MessageMatchers.JSON_PATH, "$.a.b", "yes"), 300, true, () -> false);
        assertNull(again.found());
        var key = s.await(MessageMatchers.create(MessageMatchers.KEY_EQUALS, "k1", ""), 300, false, () -> false);
        assertEquals("k1", key.found().key());
        var contains = s.await(MessageMatchers.create(MessageMatchers.CONTAINS, "\"a\":1", ""), 300, false, () -> false);
        assertNotNull(contains.found());
        var cancelled = s.await(MessageMatchers.create(MessageMatchers.CONTAINS, "nope", ""), 5000, false, () -> true);
        assertTrue(cancelled.cancelled());
        s.fail("boom");
        assertEquals("boom", s.await(MessageMatchers.create(MessageMatchers.CONTAINS, "nope", ""), 5000, false,
                () -> false).failure());
    }

    @Test
    void storeIsBounded() {
        MessageStore s = new MessageStore(3);
        for (int i = 0; i < 10; i++) {
            s.add("t", 0, i, null, "{}", i);
        }
        assertEquals(3, s.size());
        assertEquals(10, s.totalReceived());
    }
}
