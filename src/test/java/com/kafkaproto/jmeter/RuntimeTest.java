package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.consumer.MessageStore;
import com.kafkaproto.jmeter.producer.ProducerRuntime;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RuntimeTest {

    private static KafkaSettings settings() {
        return new KafkaSettings("t", "localhost:9092", "SASL_PLAINTEXT", "PLAIN", "u", "p", "", "", "", false, "");
    }

    @Test
    void consumerReadsDecodesAndStopsCleanly() throws Exception {
        ProtoSupport ps = TestProto.support();
        byte[] msg = ps.fromJson("{\"name\":\"hello\",\"n\":3}", ps.require(TestProto.PAYLOAD), false);
        Map<String, TopicSpec> topics = TopicSpec.parse("pay|topic.pay|" + TestProto.PAYLOAD);
        TopicPartition tp = new TopicPartition("topic.pay", 0);
        ConsumerRuntime rt = new ConsumerRuntime("t", settings(), ps, topics, false, 100, props -> {
            assertFalse(props.containsKey("group.id"));
            MockConsumer<String, byte[]> c = new MockConsumer<>(OffsetResetStrategy.LATEST);
            c.updatePartitions("topic.pay", List.of(new PartitionInfo("topic.pay", 0, null, null, null)));
            c.updateEndOffsets(Map.of(tp, 5L));
            c.updateBeginningOffsets(Map.of(tp, 0L));
            c.schedulePollTask(() -> {
                c.addRecord(new ConsumerRecord<>("topic.pay", 0, 5L, "key-1", msg));
                c.addRecord(new ConsumerRecord<>("topic.pay", 0, 6L, "key-2", new byte[]{(byte) 0xff, 0x01}));
            });
            return c;
        });
        rt.start(10_000);
        assertTrue(rt.isRunning());
        MessageStore store = rt.store("pay");
        var r = store.await(MessageMatchers.create(MessageMatchers.KEY_EQUALS, "key-1", ""), 5000, true, () -> false);
        assertNotNull(r.found());
        assertEquals("{\"name\":\"hello\",\"n\":3}", r.found().json());
        assertEquals(5L, r.found().offset());
        var bad = store.await(MessageMatchers.create(MessageMatchers.KEY_EQUALS, "key-2", ""), 5000, true, () -> false);
        assertTrue(bad.found().json().contains("_rawBase64"));
        assertThrows(IllegalArgumentException.class, () -> rt.store("nope"));
        rt.stop();
        assertFalse(rt.isRunning());
    }

    @Test
    void consumerStartFailureIsReported() throws Exception {
        ProtoSupport ps = TestProto.support();
        Map<String, TopicSpec> topics = TopicSpec.parse("pay|missing|" + TestProto.PAYLOAD);
        ConsumerRuntime rt = new ConsumerRuntime("t", settings(), ps, topics, false, 10,
                props -> new MockConsumer<>(OffsetResetStrategy.LATEST));
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> rt.start(10_000));
        assertTrue(e.getMessage().contains("missing"), e.getMessage());
    }

    @Test
    void producerConvertsJsonAndSendsWithKey() throws Exception {
        ProtoSupport ps = TestProto.support();
        MockProducer<String, byte[]> mock = new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
        ProducerRuntime rt = new ProducerRuntime("t", settings(), ps,
                TopicSpec.parse("pay|topic.pay|" + TestProto.PAYLOAD), "all", false, props -> mock);
        var res = rt.send("pay", "k1", "{\"name\":\"z\",\"n\":9}", null, 5000);
        assertEquals("topic.pay", res.topic());
        assertEquals(1, mock.history().size());
        assertEquals("k1", mock.history().get(0).key());
        assertEquals("{\"name\":\"z\",\"n\":9}", res.sentJson());
        assertArrayEquals(ps.fromJson("{\"name\":\"z\",\"n\":9}", ps.require(TestProto.PAYLOAD), false),
                mock.history().get(0).value());
        assertThrows(com.google.protobuf.InvalidProtocolBufferException.class,
                () -> rt.send("pay", null, "{not json", null, 1000));
        assertThrows(IllegalArgumentException.class, () -> rt.send("zzz", null, "{}", null, 1000));
        assertThrows(IllegalArgumentException.class, () -> new ProducerRuntime("t", settings(), ps,
                TopicSpec.parse("a|b|no.Such"), "all", false, p -> mock));
        rt.close();
        assertTrue(mock.closed());
    }
}
