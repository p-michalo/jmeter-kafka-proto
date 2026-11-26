package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.consumer.KafkaProtoLastMessagesSampler;
import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.consumer.MessageMatchers;
import com.kafkaproto.jmeter.producer.KafkaProtoProducerSampler;
import com.kafkaproto.jmeter.producer.ProducerRuntime;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;
import org.apache.jmeter.util.JMeterUtils;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** The Request tab of every sampler starts with a clear block naming the topic. */
class SamplerInfoTest {

    @Test
    void sendShowsTopicAndHeaders() throws Exception {
        JMeterUtils.setLocale(Locale.ENGLISH);
        ProtoSupport ps = TestProto.support();
        TestElement cfg = new ConfigTestElement();
        cfg.setProperty(KafkaSettings.P_NAME, "si-p");
        KafkaProtoRegistry.startProducer(cfg, (c, s) -> new ProducerRuntime("si-p",
                new KafkaSettings("si-p", "broker-a:443", "PLAINTEXT", "", "", "", "", "", "", false, ""), ps,
                TopicSpec.parse("pay|topic.pay|" + TestProto.PAYLOAD), "all", false,
                props -> new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer())));
        try {
            KafkaProtoProducerSampler s = new KafkaProtoProducerSampler();
            s.setName("send");
            s.setProperty(KafkaProtoProducerSampler.P_CONFIG, "si-p");
            s.setProperty(KafkaProtoProducerSampler.P_ALIAS, "pay");
            s.setProperty(KafkaProtoProducerSampler.P_MESSAGE, "{\"name\":\"z\"}");
            s.setProperty(KafkaProtoProducerSampler.P_HEADERS, "uber-trace-id: a:b:0:1");
            SampleResult r = s.sample(null);
            assertTrue(r.isSuccessful(), r.getResponseMessage());
            String req = r.getSamplerData();
            assertTrue(req.startsWith("== SEND TO ====="), req);
            assertTrue(req.contains("\nTopic : topic.pay\n"), req);
            assertTrue(req.contains("\nAlias : pay\n"), req);
            assertTrue(req.contains("\nType  : " + TestProto.PAYLOAD + "\n"), req);
            assertTrue(req.contains("\nKafka : si-p (broker-a:443)\n"), req);
            assertTrue(req.contains("Key   : <none>\nHeaders:\n  uber-trace-id: a:b:0:1\n\nMessage:\n{"), req);

            s.setProperty(KafkaProtoProducerSampler.P_ALIAS, "nope");
            r = s.sample(null);
            assertFalse(r.isSuccessful());
            assertTrue(r.getSamplerData().contains("Topic : ? (not resolved: Unknown topic alias 'nope'"),
                    r.getSamplerData());
        } finally {
            KafkaProtoRegistry.stopProducer("si-p");
        }
    }

    @Test
    void waitAndLastShowTopic() throws Exception {
        JMeterUtils.setLocale(Locale.ENGLISH);
        ProtoSupport ps = TestProto.support();
        TopicPartition tp = new TopicPartition("topic.env", 0);
        TestElement cfg = new ConfigTestElement();
        cfg.setProperty(KafkaSettings.P_NAME, "si-c");
        KafkaProtoRegistry.startConsumer(cfg, (c, s) -> {
            ConsumerRuntime rt = new ConsumerRuntime("si-c",
                    new KafkaSettings("si-c", "broker-b:9093", "PLAINTEXT", "", "", "", "", "", "", false, ""), ps,
                    TopicSpec.parse("env|topic.env|" + TestProto.ENVELOPE), false, 100, props -> {
                MockConsumer<String, byte[]> mc = new MockConsumer<>(OffsetResetStrategy.LATEST);
                mc.updatePartitions("topic.env", List.of(new PartitionInfo("topic.env", 0, null, null, null)));
                mc.updateEndOffsets(Map.of(tp, 0L));
                mc.updateBeginningOffsets(Map.of(tp, 0L));
                return mc;
            });
            rt.start(10_000);
            return rt;
        });
        try {
            JMeterContextService.getContext().setVariables(new JMeterVariables());
            KafkaProtoWaitSampler w = new KafkaProtoWaitSampler();
            w.setName("wait");
            w.setProperty(KafkaProtoWaitSampler.P_CONFIG, "si-c");
            w.setProperty(KafkaProtoWaitSampler.P_ALIAS, "env");
            w.setProperty(KafkaProtoWaitSampler.P_MATCH_TYPE, MessageMatchers.ANY);
            w.setProperty(KafkaProtoWaitSampler.P_TIMEOUT, "0");
            String req = w.sample(null).getSamplerData();
            assertTrue(req.startsWith("== RECEIVE FROM ="), req);
            assertTrue(req.contains("\nTopic : topic.env\n") && req.contains("\nKafka : si-c (broker-b:9093)\n"), req);
            assertTrue(req.contains("Match      : " + MessageMatchers.ANY), req);

            w.setProperty(KafkaProtoWaitSampler.P_CONFIG, "missing-config");
            req = w.sample(null).getSamplerData();
            assertTrue(req.contains("Topic : ? (not resolved: "), req);
            assertTrue(req.contains("Kafka : missing-config"), req);

            KafkaProtoLastMessagesSampler l = new KafkaProtoLastMessagesSampler();
            l.setName("last");
            l.setProperty(KafkaProtoLastMessagesSampler.P_CONFIG, "si-c");
            l.setProperty(KafkaProtoLastMessagesSampler.P_ALIAS, "env");
            l.setProperty(KafkaProtoLastMessagesSampler.P_TIMEOUT, "2");
            req = l.sample(null).getSamplerData();
            assertTrue(req.startsWith("== RECEIVE FROM ="), req);
            assertTrue(req.contains("\nTopic : topic.env\n"), req);
        } finally {
            KafkaProtoRegistry.stopConsumer("si-c");
        }
    }
}
