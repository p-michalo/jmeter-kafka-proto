package com.kafkaproto.jmeter.producer;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.engine.util.NoThreadClone;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.testelement.TestStateListener;

import java.util.Map;

/** Config element: connection settings and the topics a producer sampler can write to (alias -> topic + type). */
public class KafkaProtoProducerConfig extends ConfigTestElement implements TestStateListener, NoThreadClone {

    private static final long serialVersionUID = 1L;

    public static final String P_ACKS = "kafkaproto.producer.acks";

    @Override
    public void testStarted() {
        KafkaProtoRegistry.startProducer(this, KafkaProtoProducerConfig::build);
    }

    @Override
    public void testStarted(String host) {
        testStarted();
    }

    @Override
    public void testEnded() {
        KafkaProtoRegistry.stopProducer(KafkaSettings.from(this).name());
    }

    @Override
    public void testEnded(String host) {
        testEnded();
    }

    public static ProducerRuntime build(TestElement config, KafkaSettings settings) {
        ProtoSupport proto = ProtoSupport.load(config.getPropertyAsString(KafkaSettings.P_DESC));
        Map<String, TopicSpec> topics = TopicSpec.parse(config.getPropertyAsString(KafkaSettings.P_TOPICS));
        if (topics.isEmpty()) {
            throw new IllegalArgumentException("No topics defined in Kafka Proto Producer Config '"
                    + settings.name() + "'");
        }
        return new ProducerRuntime(settings.name(), settings, proto, topics,
                config.getPropertyAsString(P_ACKS), config.getPropertyAsBoolean(KafkaSettings.P_IGNORE_UNKNOWN),
                ProducerRuntime.kafkaFactory());
    }
}
