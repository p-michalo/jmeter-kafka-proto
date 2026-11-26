package com.kafkaproto.jmeter.producer;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.SamplerInfo;
import org.apache.jmeter.samplers.AbstractSampler;
import org.apache.jmeter.samplers.Entry;
import org.apache.jmeter.samplers.SampleResult;

import java.nio.charset.StandardCharsets;

/** Sampler: converts the JSON message to protobuf and sends it to the topic of the chosen alias. */
public class KafkaProtoProducerSampler extends AbstractSampler {

    private static final long serialVersionUID = 1L;

    public static final String P_CONFIG = "kafkaproto.send.config";
    public static final String P_ALIAS = "kafkaproto.send.alias";
    public static final String P_KEY = "kafkaproto.send.key";
    public static final String P_MESSAGE = "kafkaproto.send.message";
    public static final String P_TIMEOUT = "kafkaproto.send.timeout.seconds";
    /** Record headers, one {@code name: value} per line; blank lines and lines starting with # are skipped. */
    public static final String P_HEADERS = "kafkaproto.send.headers";

    /**
     * Parses {@code name: value} lines (split at the first colon, both sides trimmed). A header with an empty value
     * is skipped, so a header can be switched off with an empty JMeter variable.
     *
     * @throws IllegalArgumentException for a line without a colon or with an empty name
     */
    public static java.util.Map<String, String> parseHeaders(String text) {
        java.util.Map<String, String> h = new java.util.LinkedHashMap<>();
        if (text == null) {
            return h;
        }
        for (String line : text.split("\\r?\\n")) {
            String l = line.trim();
            if (l.isEmpty() || l.startsWith("#")) {
                continue;
            }
            int c = l.indexOf(':');
            if (c <= 0) {
                throw new IllegalArgumentException("Header line must be 'name: value': " + l);
            }
            String value = l.substring(c + 1).trim();
            if (!value.isEmpty()) {
                h.put(l.substring(0, c).trim(), value);
            }
        }
        return h;
    }

    @Override
    public SampleResult sample(Entry e) {
        SampleResult res = new SampleResult();
        res.setSampleLabel(getName());
        res.setDataType(SampleResult.TEXT);
        res.setDataEncoding(StandardCharsets.UTF_8.name());
        String alias = getPropertyAsString(P_ALIAS).trim();
        String key = getPropertyAsString(P_KEY);
        String message = getPropertyAsString(P_MESSAGE);
        String config = getPropertyAsString(P_CONFIG);
        java.util.Map<String, String> headers;
        String block;
        ProducerRuntime rt = null;
        try {
            rt = KafkaProtoRegistry.producer(config, KafkaProtoProducerConfig::build);
            block = SamplerInfo.topicBlock(SamplerInfo.SEND, rt.spec(alias), config, rt.bootstrap());
        } catch (RuntimeException ex) {
            block = SamplerInfo.unresolvedBlock(SamplerInfo.SEND, alias, config, String.valueOf(ex.getMessage()));
        }
        try {
            headers = parseHeaders(getPropertyAsString(P_HEADERS));
        } catch (IllegalArgumentException ex) {
            res.setSamplerData(block + "Headers: " + getPropertyAsString(P_HEADERS));
            res.sampleStart();
            fail(res, "BAD_HEADERS", ex);
            return res;
        }
        StringBuilder hs = new StringBuilder();
        headers.forEach((k, v) -> hs.append("\nheader ").append(k).append(": ").append(v));
        res.setSamplerData(block + "Key   : " + (key.isEmpty() ? "<none>" : key)
                + (hs.length() == 0 ? "\nHeaders: <none>" : "\nHeaders:" + hs.toString().replace("\nheader ", "\n  "))
                + "\n\nMessage:\n" + ProtoSupport.pretty(message));
        res.sampleStart();
        try {
            if (rt == null) {   // the error again, now as the sample result
                rt = KafkaProtoRegistry.producer(config, KafkaProtoProducerConfig::build);
            }
            long timeoutMs = Math.max(1, getPropertyAsLong(P_TIMEOUT, 30)) * 1000L;
            ProducerRuntime.SendResult r = rt.send(alias, key, message, headers.isEmpty() ? null : headers, timeoutMs);
            res.sampleEnd();
            res.setResponseData(ProtoSupport.pretty(r.sentJson()), StandardCharsets.UTF_8.name());
            res.setResponseHeaders("topic: " + r.topic() + "\npartition: " + r.metadata().partition()
                    + "\noffset: " + r.metadata().offset() + "\nbytes: " + r.bytes() + hs);
            res.setResponseCodeOK();
            res.setResponseMessage("Sent to " + r.topic() + " partition " + r.metadata().partition()
                    + " offset " + r.metadata().offset());
            res.setSuccessful(true);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            fail(res, "INTERRUPTED", ie);
        } catch (Exception ex) {
            fail(res, ex instanceof com.google.protobuf.InvalidProtocolBufferException ? "INVALID_JSON" : "ERROR", ex);
        }
        return res;
    }

    private static void fail(SampleResult res, String code, Exception ex) {
        res.sampleEnd();
        res.setResponseCode(code);
        res.setResponseMessage(String.valueOf(ex.getMessage()));
        res.setResponseData(String.valueOf(ex), StandardCharsets.UTF_8.name());
        res.setSuccessful(false);
    }
}
