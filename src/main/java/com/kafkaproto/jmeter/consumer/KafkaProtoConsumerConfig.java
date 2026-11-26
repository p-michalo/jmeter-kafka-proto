package com.kafkaproto.jmeter.consumer;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import org.apache.jmeter.config.ConfigElement;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.testelement.TestStateListener;
import org.apache.jmeter.engine.util.NoThreadClone;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Config element: connection settings plus the topics to listen on. At test start it opens one background reader
 * per topic (positioned at the end of the topic) and keeps decoded messages until the test ends.
 */
public class KafkaProtoConsumerConfig extends ConfigTestElement implements TestStateListener, NoThreadClone {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(KafkaProtoConsumerConfig.class);

    public static final String P_FROM_BEGINNING = "kafkaproto.consumer.from.beginning";
    public static final String P_MAX_STORED = "kafkaproto.consumer.max.stored";
    public static final String P_READY_TIMEOUT = "kafkaproto.consumer.ready.timeout";

    public static final int DEFAULT_MAX_STORED = 10000;
    public static final int DEFAULT_READY_TIMEOUT_SECONDS = 60;

    @Override
    public void testStarted() {
        KafkaProtoRegistry.startConsumer(this, KafkaProtoConsumerConfig::build);
    }

    @Override
    public void testStarted(String host) {
        testStarted();
    }

    @Override
    public void testEnded() {
        KafkaProtoRegistry.stopConsumer(KafkaSettings.from(this).name());
    }

    @Override
    public void testEnded(String host) {
        testEnded();
    }

    /** Builds and starts the runtime; also used on demand by the samplers. */
    public static ConsumerRuntime build(TestElement config, KafkaSettings settings) {
        ProtoSupport proto = ProtoSupport.load(config.getPropertyAsString(KafkaSettings.P_DESC));
        Map<String, TopicSpec> topics = TopicSpec.parse(config.getPropertyAsString(KafkaSettings.P_TOPICS));
        if (topics.isEmpty()) {
            throw new IllegalArgumentException("No topics defined in Kafka Proto Consumer Config '"
                    + settings.name() + "'");
        }
        int max = config.getPropertyAsInt(P_MAX_STORED, DEFAULT_MAX_STORED);
        int readySeconds = config.getPropertyAsInt(P_READY_TIMEOUT, DEFAULT_READY_TIMEOUT_SECONDS);
        ConsumerRuntime rt = new ConsumerRuntime(settings.name(), settings, proto, topics,
                config.getPropertyAsBoolean(P_FROM_BEGINNING, false), max, ConsumerRuntime.kafkaFactory());
        LOG.info("Starting Kafka consumer: {}", settings);
        rt.start(readySeconds * 1000L);
        return rt;
    }

    @Override
    public boolean expectsModification() {
        return false;
    }

    @Override
    public void addConfigElement(ConfigElement config) {
        // nothing to merge
    }
}
