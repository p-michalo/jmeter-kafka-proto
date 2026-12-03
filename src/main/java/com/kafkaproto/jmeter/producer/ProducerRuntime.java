package com.kafkaproto.jmeter.producer;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.kafkaproto.jmeter.common.KafkaLogging;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** Shared, thread-safe producer: converts JSON to protobuf and sends to the topic of an alias. */
public final class ProducerRuntime {

    private static final Logger LOG = LoggerFactory.getLogger(ProducerRuntime.class);

    /** Outcome of a successful send. */
    public static final class SendResult {
        private final RecordMetadata metadata;
        private final String topic;
        private final int bytes;
        private final String sentJson;

        SendResult(RecordMetadata metadata, String topic, int bytes, String sentJson) {
            this.metadata = metadata;
            this.topic = topic;
            this.bytes = bytes;
            this.sentJson = sentJson;
        }

        public RecordMetadata metadata() {
            return metadata;
        }

        public String topic() {
            return topic;
        }

        /** Size of the protobuf payload. */
        public int bytes() {
            return bytes;
        }

        /** The message as encoded on the wire, decoded back to compact JSON (shows defaults, resolved Any). */
        public String sentJson() {
            return sentJson;
        }
    }

    private final String name;
    private final ProtoSupport proto;
    private final Map<String, TopicSpec> topics;
    private final boolean ignoreUnknownFields;
    private final Producer<String, byte[]> producer;
    private final String bootstrap;

    public ProducerRuntime(String name, KafkaSettings settings, ProtoSupport proto, Map<String, TopicSpec> topics,
                           String acks, boolean ignoreUnknownFields,
                           Function<Properties, Producer<String, byte[]>> factory) {
        this.name = name;
        this.bootstrap = settings.bootstrap();
        this.proto = proto;
        this.topics = topics;
        this.ignoreUnknownFields = ignoreUnknownFields;
        for (TopicSpec s : topics.values()) {
            proto.require(s.type());   // fail early on a wrong type name
        }
        KafkaLogging.quietKafkaClients();
        Properties p = new Properties();
        p.put("client.id", "jmeter-kafkaproto-producer-" + name + "-" + System.nanoTime());
        p.put("acks", acks == null || acks.isBlank() ? "all" : acks.trim());
        p.putAll(settings.toProperties());
        List<String> certs = settings.checkTrustStore();
        if (!certs.isEmpty()) {
            LOG.info("Kafka producer '{}' truststore trusts: {}", name, certs);
        }
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        this.producer = factory.apply(p);
        LOG.info("Kafka producer '{}' created for {}", name, topics.values());
    }

    public static Function<Properties, Producer<String, byte[]>> kafkaFactory() {
        return KafkaProducer::new;
    }

    public String name() {
        return name;
    }

    /** Bootstrap servers of this producer. */
    public String bootstrap() {
        return bootstrap;
    }

    public ProtoSupport proto() {
        return proto;
    }

    public Set<String> aliases() {
        return Collections.unmodifiableSet(topics.keySet());
    }

    public TopicSpec spec(String alias) {
        TopicSpec s = topics.get(alias == null ? null : alias.trim());
        if (s == null) {
            throw new IllegalArgumentException("Unknown topic alias '" + alias + "' in producer '" + name
                    + "'. Defined: " + topics.keySet());
        }
        return s;
    }

    /**
     * @param key may be null or empty (no key)
     * @param headers may be null; Kafka record headers, written as UTF-8
     * @throws InvalidProtocolBufferException if the JSON does not match the message type
     */
    public SendResult send(String alias, String key, String json, Map<String, String> headers, long timeoutMillis)
            throws InvalidProtocolBufferException, ExecutionException, TimeoutException, InterruptedException {
        TopicSpec spec = spec(alias);
        Descriptor type = proto.require(spec.type());
        byte[] bytes = proto.fromJson(json, type, ignoreUnknownFields);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(spec.topic(),
                key == null || key.isEmpty() ? null : key, bytes);
        if (headers != null) {
            headers.forEach((k, v) -> record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
        }
        RecordMetadata md = producer.send(record).get(timeoutMillis, TimeUnit.MILLISECONDS);
        String sent;
        try {
            sent = proto.toJson(bytes, type);
        } catch (InvalidProtocolBufferException e) {
            sent = json;
        }
        return new SendResult(md, spec.topic(), bytes.length, sent);
    }

    public void close() {
        try {
            producer.flush();
            producer.close(java.time.Duration.ofSeconds(5));
            LOG.info("Kafka producer '{}' closed", name);
        } catch (RuntimeException e) {
            LOG.warn("Kafka producer '{}' close failed: {}", name, e.toString());
        }
    }
}
