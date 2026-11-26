package com.kafkaproto.jmeter.common;

import com.kafkaproto.jmeter.consumer.ConsumerRuntime;
import com.kafkaproto.jmeter.producer.ProducerRuntime;
import org.apache.jmeter.testelement.TestElement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Static registry of running consumers and producers, keyed by the name given in the config element. Scripts (JSR223)
 * can use it too: {@code KafkaProtoRegistry.consumer("default").store("txlog")}.
 */
public final class KafkaProtoRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaProtoRegistry.class);

    private static final Map<String, ConsumerRuntime> CONSUMERS = new ConcurrentHashMap<>();
    private static final Map<String, ProducerRuntime> PRODUCERS = new ConcurrentHashMap<>();
    private static final Map<String, String> FAILURES = new ConcurrentHashMap<>();
    /** Config elements that could not be started at test start (unresolved variables), started on first use. */
    private static final Map<String, TestElement> PENDING = new ConcurrentHashMap<>();

    private KafkaProtoRegistry() {
    }

    // ---- consumers ------------------------------------------------------------------------------------------

    /** Starts (or restarts) the consumer defined by a config element. */
    public static synchronized void startConsumer(TestElement config, ConsumerFactoryFromConfig builder) {
        KafkaSettings settings = KafkaSettings.from(config);
        String key = settings.name();
        stopConsumer(key);
        PENDING.remove("c:" + key);
        FAILURES.remove("c:" + key);
        if (settings.hasUnresolvedVariables() && !isRunningInThread()) {
            LOG.warn("Consumer '{}': some values still contain unresolved ${...} at test start; "
                    + "readers will start on first use (messages sent before that are missed)", key);
            PENDING.put("c:" + key, config);
            return;
        }
        try {
            ConsumerRuntime rt = builder.build(config, settings);
            CONSUMERS.put(key, rt);
        } catch (RuntimeException e) {
            String why = e instanceof IllegalArgumentException ? e.getMessage() : TrustStores.causeChain(e);
            FAILURES.put("c:" + key, why);
            LOG.error("Consumer '{}' failed to start: {}", key, why, e);
        }
    }

    public static synchronized void stopConsumer(String name) {
        ConsumerRuntime rt = CONSUMERS.remove(name);
        if (rt != null) {
            rt.stop();
        }
        PENDING.remove("c:" + name);
    }

    /**
     * @param name registry name; blank selects the only consumer if exactly one is defined
     * @throws IllegalStateException with the start failure or a hint when there is none
     */
    public static synchronized ConsumerRuntime consumer(String name, ConsumerFactoryFromConfig builder) {
        String key = resolve(name, CONSUMERS.keySet(), PENDING, FAILURES, "c:");
        ConsumerRuntime rt = CONSUMERS.get(key);
        if (rt != null) {
            return rt;
        }
        TestElement pending = PENDING.get("c:" + key);
        if (pending != null) {
            startConsumer(pending, builder);
            rt = CONSUMERS.get(key);
            if (rt != null) {
                return rt;
            }
        }
        String failure = FAILURES.get("c:" + key);
        throw new IllegalStateException(failure != null ? failure
                : "No Kafka Proto Consumer Config named '" + key + "' is running. Running: " + CONSUMERS.keySet());
    }

    /** Scripting access to a running consumer (no on-demand start). */
    public static ConsumerRuntime consumer(String name) {
        return consumer(name, null);
    }

    // ---- producers ------------------------------------------------------------------------------------------

    public static synchronized void startProducer(TestElement config, ProducerFactoryFromConfig builder) {
        KafkaSettings settings = KafkaSettings.from(config);
        String key = settings.name();
        stopProducer(key);
        PENDING.remove("p:" + key);
        FAILURES.remove("p:" + key);
        if (settings.hasUnresolvedVariables() && !isRunningInThread()) {
            PENDING.put("p:" + key, config);
            return;
        }
        try {
            PRODUCERS.put(key, builder.build(config, settings));
        } catch (RuntimeException e) {
            String why = e instanceof IllegalArgumentException ? e.getMessage() : TrustStores.causeChain(e);
            FAILURES.put("p:" + key, why);
            LOG.error("Producer '{}' failed to start: {}", key, why, e);
        }
    }

    public static synchronized void stopProducer(String name) {
        ProducerRuntime rt = PRODUCERS.remove(name);
        if (rt != null) {
            rt.close();
        }
        PENDING.remove("p:" + name);
    }

    public static synchronized ProducerRuntime producer(String name, ProducerFactoryFromConfig builder) {
        String key = resolve(name, PRODUCERS.keySet(), PENDING, FAILURES, "p:");
        ProducerRuntime rt = PRODUCERS.get(key);
        if (rt != null) {
            return rt;
        }
        TestElement pending = PENDING.get("p:" + key);
        if (pending != null) {
            startProducer(pending, builder);
            rt = PRODUCERS.get(key);
            if (rt != null) {
                return rt;
            }
        }
        String failure = FAILURES.get("p:" + key);
        throw new IllegalStateException(failure != null ? failure
                : "No Kafka Proto Producer Config named '" + key + "' is running. Running: " + PRODUCERS.keySet());
    }

    public static ProducerRuntime producer(String name) {
        return producer(name, null);
    }

    /** Stops everything (used when a test ends). */
    public static synchronized void stopAll() {
        for (String n : CONSUMERS.keySet().toArray(new String[0])) {
            stopConsumer(n);
        }
        for (String n : PRODUCERS.keySet().toArray(new String[0])) {
            stopProducer(n);
        }
        PENDING.clear();
        FAILURES.clear();
    }

    // ---- helpers --------------------------------------------------------------------------------------------

    private static String resolve(String name, java.util.Set<String> running, Map<String, TestElement> pending,
                                  Map<String, String> failures, String prefix) {
        if (name != null && !name.trim().isEmpty()) {
            return name.trim();
        }
        java.util.Set<String> all = new java.util.LinkedHashSet<>(running);
        for (String k : pending.keySet()) {
            if (k.startsWith(prefix)) {
                all.add(k.substring(prefix.length()));
            }
        }
        for (String k : failures.keySet()) {
            if (k.startsWith(prefix)) {
                all.add(k.substring(prefix.length()));
            }
        }
        if (all.size() == 1) {
            return all.iterator().next();
        }
        throw new IllegalStateException("Config name not set and " + all.size() + " configs are defined: " + all);
    }

    /** True on a JMeter sampler thread, where ${...} variables of the thread are available. */
    private static boolean isRunningInThread() {
        return org.apache.jmeter.threads.JMeterContextService.getContext().getThread() != null;
    }

    /** Builds a {@link ConsumerRuntime} from a config element (kept as an interface to avoid a package cycle). */
    @FunctionalInterface
    public interface ConsumerFactoryFromConfig {
        ConsumerRuntime build(TestElement config, KafkaSettings settings);
    }

    @FunctionalInterface
    public interface ProducerFactoryFromConfig {
        ProducerRuntime build(TestElement config, KafkaSettings settings);
    }
}
