package com.kafkaproto.jmeter.consumer;

import com.google.protobuf.Descriptors.Descriptor;
import com.kafkaproto.jmeter.common.KafkaLogging;
import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.TopicSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Background readers for a set of topics. One daemon thread per topic owns one {@link Consumer} (consumers are not
 * thread-safe), decodes every record to JSON and puts it in that topic's {@link MessageStore}.
 * <p>
 * Partitions are assigned manually (no consumer group, like {@code kcat -C}): no group ACL is needed and the
 * reader is positioned immediately.
 */
public final class ConsumerRuntime {

    private static final Logger LOG = LoggerFactory.getLogger(ConsumerRuntime.class);

    private final String name;
    private final KafkaSettings settings;
    private final ProtoSupport proto;
    private final Map<String, TopicSpec> topics;
    private final boolean fromBeginning;
    private final Function<Properties, Consumer<String, byte[]>> factory;
    private final Map<String, MessageStore> stores = new LinkedHashMap<>();
    private final List<Reader> readers = new ArrayList<>();
    private volatile boolean running;

    public ConsumerRuntime(String name, KafkaSettings settings, ProtoSupport proto, Map<String, TopicSpec> topics,
                           boolean fromBeginning, int maxStoredPerTopic,
                           Function<Properties, Consumer<String, byte[]>> factory) {
        this.name = name;
        this.settings = settings;
        this.proto = proto;
        this.topics = topics;
        this.fromBeginning = fromBeginning;
        this.factory = factory;
        for (String alias : topics.keySet()) {
            stores.put(alias, new MessageStore(maxStoredPerTopic));
        }
    }

    /** Production factory: a real {@link KafkaConsumer}. */
    public static Function<Properties, Consumer<String, byte[]>> kafkaFactory() {
        return KafkaConsumer::new;
    }

    public String name() {
        return name;
    }

    /** Bootstrap servers of this consumer. */
    public String bootstrap() {
        return settings.bootstrap();
    }

    public java.util.Set<String> aliases() {
        return Collections.unmodifiableSet(stores.keySet());
    }

    /** The store of an alias; throws a helpful error for an unknown alias. */
    public MessageStore store(String alias) {
        MessageStore s = stores.get(alias == null ? null : alias.trim());
        if (s == null) {
            throw new IllegalArgumentException("Unknown topic alias '" + alias + "' in consumer '" + name
                    + "'. Defined: " + stores.keySet());
        }
        return s;
    }

    public TopicSpec spec(String alias) {
        return topics.get(alias);
    }

    public ProtoSupport proto() {
        return proto;
    }

    /**
     * Reads the last {@code count} messages currently on the topic of {@code alias}, like
     * {@code kcat -C -o-N -cN -e}: a separate short-lived consumer (no group), independent of the background reader
     * and its store. With several partitions the newest {@code count} by timestamp are returned.
     *
     * @return oldest first; fewer than {@code count} if the topic holds fewer
     */
    public List<MessageStore.Received> lastMessages(String alias, int count, long timeoutMillis) {
        TopicSpec spec = topics.get(alias == null ? null : alias.trim());
        if (spec == null) {
            throw new IllegalArgumentException("Unknown topic alias '" + alias + "' in consumer '" + name
                    + "'. Defined: " + topics.keySet());
        }
        int n = Math.max(1, count);
        Descriptor type = proto.require(spec.type());
        Properties p = new Properties();
        p.put("client.id", "jmeter-kafkaproto-last-" + name + "-" + spec.alias() + "-" + System.nanoTime());
        p.put("enable.auto.commit", "false");
        p.putAll(settings.toProperties());
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        long deadline = System.currentTimeMillis() + timeoutMillis;
        List<ConsumerRecord<String, byte[]>> got = new ArrayList<>();
        try (Consumer<String, byte[]> c = factory.apply(p)) {
            List<PartitionInfo> infos = c.partitionsFor(spec.topic(), Duration.ofMillis(timeoutMillis));
            if (infos == null || infos.isEmpty()) {
                throw new IllegalStateException("topic '" + spec.topic() + "' not found, or the user may not describe it");
            }
            List<TopicPartition> tps = new ArrayList<>();
            for (PartitionInfo i : infos) {
                tps.add(new TopicPartition(i.topic(), i.partition()));
            }
            c.assign(tps);
            Map<TopicPartition, Long> end = c.endOffsets(tps, Duration.ofMillis(timeoutMillis));
            Map<TopicPartition, Long> begin = c.beginningOffsets(tps, Duration.ofMillis(timeoutMillis));
            Map<TopicPartition, Long> pending = new LinkedHashMap<>();
            for (TopicPartition tp : tps) {
                long e = end.getOrDefault(tp, 0L);
                long b = begin.getOrDefault(tp, 0L);
                if (e > b) {
                    c.seek(tp, Math.max(b, e - n));
                    pending.put(tp, e);
                }
            }
            c.pause(tps.stream().filter(tp -> !pending.containsKey(tp)).collect(java.util.stream.Collectors.toList()));
            while (!pending.isEmpty() && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, byte[]> r : c.poll(Duration.ofMillis(300))) {
                    TopicPartition tp = new TopicPartition(r.topic(), r.partition());
                    Long e = pending.get(tp);
                    if (e != null && r.offset() < e) {
                        got.add(r);
                    }
                }
                pending.entrySet().removeIf(en -> c.position(en.getKey()) >= en.getValue());
            }
            if (!pending.isEmpty()) {
                LOG.warn("[{}] last {} messages: not all partitions read within {} ms: {}", spec.alias(), n,
                        timeoutMillis, pending.keySet());
            }
        }
        got.sort(java.util.Comparator.<ConsumerRecord<String, byte[]>>comparingLong(ConsumerRecord::timestamp)
                .thenComparingInt(ConsumerRecord::partition).thenComparingLong(ConsumerRecord::offset));
        List<ConsumerRecord<String, byte[]>> last = got.subList(Math.max(0, got.size() - n), got.size());
        List<MessageStore.Received> out = new ArrayList<>();
        long seq = 0;
        for (ConsumerRecord<String, byte[]> r : last) {
            out.add(new MessageStore.Received(seq++, r.topic(), r.partition(), r.offset(), r.key(),
                    decode(r.value(), type, spec), r.timestamp(), headersOf(r)));
        }
        return out;
    }

    private String decode(byte[] value, Descriptor type, TopicSpec spec) {
        if (value == null) {
            return "null";
        }
        try {
            return proto.toJson(value, type);
        } catch (Exception e) {
            LOG.warn("[{}] cannot decode message as {}: {}", spec.alias(), spec.type(), e.getMessage());
            return ProtoSupport.undecodable(value, e.getMessage());
        }
    }

    /**
     * Starts all readers and waits until each is positioned (at the end of its topic, or the beginning when
     * configured). Messages produced after this method returns are guaranteed to be seen.
     *
     * @throws IllegalStateException if a reader cannot start; all readers are stopped in that case
     */
    public synchronized void start(long timeoutMillis) {
        if (running) {
            return;
        }
        KafkaLogging.quietKafkaClients();
        settings.toProperties();   // fail once with a clear reason (credentials, truststore) instead of once per topic
        List<String> certs = settings.checkTrustStore();
        if (!certs.isEmpty()) {
            LOG.info("Kafka consumer '{}' truststore trusts: {}", name, certs);
        }
        running = true;
        CountDownLatch ready = new CountDownLatch(topics.size());
        for (TopicSpec spec : topics.values()) {
            Descriptor type = proto.require(spec.type());
            Reader r = new Reader(spec, type, stores.get(spec.alias()), ready);
            readers.add(r);
            r.thread.start();
        }
        boolean allReady;
        try {
            allReady = ready.await(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            allReady = false;
        }
        String problem = null;
        for (Reader r : readers) {
            if (r.startFailure != null) {
                problem = "[" + r.spec.alias() + "] " + r.startFailure;
                break;
            }
        }
        if (problem == null && !allReady) {
            problem = "readers not ready within " + timeoutMillis + " ms";
        }
        if (problem != null) {
            stop();
            throw new IllegalStateException("Kafka consumer '" + name + "' failed to start: " + problem);
        }
        LOG.info("Kafka consumer '{}' ready on {}", name, topics.values());
    }

    public synchronized void stop() {
        running = false;
        for (Reader r : readers) {
            r.stopRequested = true;
            r.wakeup();
        }
        for (Reader r : readers) {
            try {
                r.thread.join(8000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (!readers.isEmpty()) {
            LOG.info("Kafka consumer '{}' closed", name);
        }
        readers.clear();
    }

    public boolean isRunning() {
        return running;
    }

    private final class Reader implements Runnable {
        final TopicSpec spec;
        final Descriptor type;
        final MessageStore store;
        final CountDownLatch ready;
        final Thread thread;
        volatile String startFailure;
        volatile boolean stopRequested;
        volatile Consumer<String, byte[]> consumer;

        Reader(TopicSpec spec, Descriptor type, MessageStore store, CountDownLatch ready) {
            this.spec = spec;
            this.type = type;
            this.store = store;
            this.ready = ready;
            this.thread = new Thread(this, "kafkaproto-reader-" + name + "-" + spec.alias());
            this.thread.setDaemon(true);
        }

        void wakeup() {
            Consumer<String, byte[]> c = consumer;
            if (c != null) {
                try {
                    c.wakeup();
                } catch (RuntimeException ignored) {
                    // already closed
                }
            }
        }

        @Override
        public void run() {
            Consumer<String, byte[]> c = null;
            try {
                Properties p = new Properties();
                p.put("client.id", "jmeter-kafkaproto-" + name + "-" + spec.alias() + "-" + System.nanoTime());
                p.put("enable.auto.commit", "false");
                p.putAll(settings.toProperties());
                p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
                p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
                c = factory.apply(p);
                consumer = c;

                List<PartitionInfo> infos = c.partitionsFor(spec.topic(), Duration.ofSeconds(30));
                if (infos == null || infos.isEmpty()) {
                    throw new IllegalStateException("topic '" + spec.topic()
                            + "' not found, or the user may not describe it");
                }
                List<TopicPartition> tps = new ArrayList<>();
                for (PartitionInfo i : infos) {
                    tps.add(new TopicPartition(i.topic(), i.partition()));
                }
                c.assign(tps);
                if (fromBeginning) {
                    c.seekToBeginning(tps);
                } else {
                    c.seekToEnd(tps);
                }
                for (TopicPartition tp : tps) {
                    c.position(tp, Duration.ofSeconds(30));   // forces the offset to be resolved now
                }
                LOG.info("[{}] reading {} partition(s) of {} from {}", spec.alias(), tps.size(), spec.topic(),
                        fromBeginning ? "the beginning" : "the end");
            } catch (Throwable t) {
                startFailure = describe(t);
                LOG.error("[{}] reader failed to start: {}", spec.alias(), startFailure);
                store.fail(startFailure);
                ready.countDown();
                closeQuietly(c);
                return;
            }
            ready.countDown();

            try {
                while (!stopRequested) {
                    ConsumerRecords<String, byte[]> records = c.poll(Duration.ofMillis(300));
                    for (ConsumerRecord<String, byte[]> r : records) {
                        handle(r);
                    }
                }
            } catch (WakeupException e) {
                // normal shutdown
            } catch (Throwable t) {
                if (!stopRequested) {
                    String msg = describe(t);
                    LOG.error("[{}] reader stopped: {}", spec.alias(), msg);
                    store.fail("reader stopped: " + msg);
                }
            } finally {
                closeQuietly(c);
                LOG.info("[{}] disconnected from {} ({} message(s) received)", spec.alias(), spec.topic(),
                        store.totalReceived());
            }
        }

        private void handle(ConsumerRecord<String, byte[]> r) {
            String json;
            if (r.value() == null) {
                json = "null";
            } else {
                try {
                    json = proto.toJson(r.value(), type);
                } catch (Exception e) {
                    LOG.warn("[{}] cannot decode {}/{} as {}: {}", spec.alias(), r.partition(), r.offset(),
                            spec.type(), e.getMessage());
                    json = ProtoSupport.undecodable(r.value(), e.getMessage());
                }
            }
            store.add(r.topic(), r.partition(), r.offset(), r.key(), json, r.timestamp(), headersOf(r));
            KafkaLogging.received(spec.alias(), r.topic(), r.partition(), r.offset(), r.key(), json);
        }

        private void closeQuietly(Consumer<String, byte[]> c) {
            if (c != null) {
                try {
                    c.close(Duration.ofSeconds(3));
                } catch (RuntimeException e) {
                    LOG.debug("[{}] close failed: {}", spec.alias(), e.toString());
                }
            }
        }
    }

    /** Record headers as UTF-8 text (a repeated header keeps its last value). */
    static Map<String, String> headersOf(ConsumerRecord<?, ?> r) {
        Map<String, String> h = new LinkedHashMap<>();
        for (org.apache.kafka.common.header.Header x : r.headers()) {
            h.put(x.key(), x.value() == null ? "" : new String(x.value(), java.nio.charset.StandardCharsets.UTF_8));
        }
        return h;
    }

    private String describe(Throwable t) {
        String chain = com.kafkaproto.jmeter.common.TrustStores.causeChain(t);
        return chain.contains("SSL handshake failed") || chain.contains("SSLHandshakeException")
                ? chain + settings.sslHint() : chain;
    }
}
