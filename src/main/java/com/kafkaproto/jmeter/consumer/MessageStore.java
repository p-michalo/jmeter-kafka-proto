package com.kafkaproto.jmeter.consumer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * Thread-safe, bounded store of decoded messages for one topic alias. A reader thread adds messages; samplers (or
 * scripts) wait for a message matching a predicate.
 */
public final class MessageStore {

    /** One received message. {@code json} is the compact JSON form of the decoded protobuf message. */
    public static final class Received {
        private final long seq;
        private final String topic;
        private final int partition;
        private final long offset;
        private final String key;
        private final String json;
        private final long timestamp;
        private final Map<String, String> headers;
        private volatile boolean consumed;

        Received(long seq, String topic, int partition, long offset, String key, String json, long timestamp) {
            this(seq, topic, partition, offset, key, json, timestamp, null);
        }

        Received(long seq, String topic, int partition, long offset, String key, String json, long timestamp,
                Map<String, String> headers) {
            this.seq = seq;
            this.topic = topic;
            this.partition = partition;
            this.offset = offset;
            this.key = key;
            this.json = json;
            this.timestamp = timestamp;
            this.headers = headers == null || headers.isEmpty() ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new java.util.LinkedHashMap<>(headers));
        }

        /** Kafka record headers (UTF-8 text; a repeated header keeps its last value); never null. */
        public Map<String, String> headers() {
            return headers;
        }

        public long seq() {
            return seq;
        }

        public String topic() {
            return topic;
        }

        public int partition() {
            return partition;
        }

        public long offset() {
            return offset;
        }

        /** Record key, or {@code null}. */
        public String key() {
            return key;
        }

        public String json() {
            return json;
        }

        /** Kafka record timestamp (epoch millis). */
        public long timestamp() {
            return timestamp;
        }

        public boolean consumed() {
            return consumed;
        }

        /** {@code partition/offset key=...} */
        public String describe() {
            return partition + "/" + offset + " key=" + key;
        }
    }

    /** Result of {@link #await}. */
    public static final class SearchResult {
        private final Received found;
        private final List<String> checked;
        private final String failure;
        private final boolean cancelled;
        private final long waitedMillis;

        SearchResult(Received found, List<String> checked, String failure, boolean cancelled, long waitedMillis) {
            this.found = found;
            this.checked = checked;
            this.failure = failure;
            this.cancelled = cancelled;
            this.waitedMillis = waitedMillis;
        }

        /** The matching message, or {@code null} on timeout, cancel or reader failure. */
        public Received found() {
            return found;
        }

        /** Descriptions of the messages that were examined and did not match (capped). */
        public List<String> checked() {
            return checked;
        }

        /** Reader failure text (e.g. authentication lost), or {@code null}. */
        public String failure() {
            return failure;
        }

        public boolean cancelled() {
            return cancelled;
        }

        public long waitedMillis() {
            return waitedMillis;
        }
    }

    private static final int MAX_CHECKED_REPORTED = 100;

    private final int maxStored;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final ArrayList<Received> items = new ArrayList<>();
    private long nextSeq;
    private long totalReceived;
    private String failure;

    public MessageStore(int maxStored) {
        this.maxStored = Math.max(1, maxStored);
    }

    public void add(String topic, int partition, long offset, String key, String json, long timestamp) {
        add(topic, partition, offset, key, json, timestamp, null);
    }

    public void add(String topic, int partition, long offset, String key, String json, long timestamp,
            Map<String, String> headers) {
        lock.lock();
        try {
            items.add(new Received(nextSeq++, topic, partition, offset, key, json, timestamp, headers));
            totalReceived++;
            if (items.size() > maxStored) {
                items.subList(0, items.size() - maxStored).clear();
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Marks the reader as failed; waiting callers return immediately with this failure. */
    public void fail(String message) {
        lock.lock();
        try {
            failure = message;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public String failure() {
        lock.lock();
        try {
            return failure;
        } finally {
            lock.unlock();
        }
    }

    /** Number of messages currently held (not yet dropped by the size limit). */
    public int size() {
        lock.lock();
        try {
            return items.size();
        } finally {
            lock.unlock();
        }
    }

    /** Number of messages received since the start, including dropped and consumed ones. */
    public long totalReceived() {
        lock.lock();
        try {
            return totalReceived;
        } finally {
            lock.unlock();
        }
    }

    public List<Received> snapshot() {
        lock.lock();
        try {
            return new ArrayList<>(items);
        } finally {
            lock.unlock();
        }
    }

    public void clear() {
        lock.lock();
        try {
            items.clear();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits until an unconsumed message matches. Messages already in the store are examined first (oldest to
     * newest), then new arrivals. The predicate is evaluated without holding the store lock.
     *
     * @param consume if true the matching message is marked consumed, so later searches skip it
     * @param cancelled polled every 200 ms; return true to abort the wait
     */
    public SearchResult await(Predicate<Received> matcher, long timeoutMillis, boolean consume,
                              BooleanSupplier cancelled) throws InterruptedException {
        long start = System.nanoTime();
        long deadline = start + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        long lastSeq = -1;
        List<String> checked = new ArrayList<>();
        while (true) {
            List<Received> candidates = new ArrayList<>();
            String failureNow;
            lock.lock();
            try {
                for (Received r : items) {
                    if (r.seq > lastSeq && !r.consumed) {
                        candidates.add(r);
                    }
                }
                failureNow = failure;
            } finally {
                lock.unlock();
            }
            for (Received r : candidates) {
                lastSeq = Math.max(lastSeq, r.seq);
                boolean hit = matcher.test(r);
                if (hit) {
                    lock.lock();
                    try {
                        if (!r.consumed) {
                            if (consume) {
                                r.consumed = true;
                            }
                            return new SearchResult(r, checked, null, false, elapsedMillis(start));
                        }
                    } finally {
                        lock.unlock();
                    }
                } else if (checked.size() < MAX_CHECKED_REPORTED) {
                    checked.add(r.describe());
                }
            }
            if (failureNow != null && candidates.isEmpty()) {
                return new SearchResult(null, checked, failureNow, false, elapsedMillis(start));
            }
            if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                return new SearchResult(null, checked, null, true, elapsedMillis(start));
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return new SearchResult(null, checked, null, false, elapsedMillis(start));
            }
            lock.lock();
            try {
                boolean newData = false;
                for (Received r : items) {
                    if (r.seq > lastSeq && !r.consumed) {
                        newData = true;
                        break;
                    }
                }
                if (!newData && failure == null) {
                    changed.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(200)));
                }
            } finally {
                lock.unlock();
            }
        }
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }
}
