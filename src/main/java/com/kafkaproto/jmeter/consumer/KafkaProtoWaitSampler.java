package com.kafkaproto.jmeter.consumer;

import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.SamplerInfo;
import org.apache.jmeter.samplers.AbstractSampler;
import org.apache.jmeter.samplers.Entry;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.samplers.Interruptible;
import org.apache.jmeter.threads.JMeterVariables;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.function.Predicate;

/** Sampler: waits for a message on a topic alias that matches a condition (data is collected by the config). */
public class KafkaProtoWaitSampler extends AbstractSampler implements Interruptible {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(KafkaProtoWaitSampler.class);

    public static final String P_CONFIG = "kafkaproto.wait.config";
    public static final String P_ALIAS = "kafkaproto.wait.alias";
    public static final String P_MATCH_TYPE = "kafkaproto.wait.match.type";
    public static final String P_EXPRESSION = "kafkaproto.wait.expression";
    public static final String P_EXPECTED = "kafkaproto.wait.expected";
    public static final String P_TIMEOUT = "kafkaproto.wait.timeout.seconds";
    public static final String P_CONSUME = "kafkaproto.wait.consume";
    public static final String P_VAR = "kafkaproto.wait.result.variable";
    /** Optional definite JSONPath (e.g. $.value): only this part is returned, the rest is logged. */
    public static final String P_EXTRACT = "kafkaproto.wait.extract.path";

    private transient volatile boolean cancelled;

    @Override
    public SampleResult sample(Entry e) {
        cancelled = false;
        SampleResult res = new SampleResult();
        res.setSampleLabel(getName());
        res.setDataType(SampleResult.TEXT);
        res.setDataEncoding(StandardCharsets.UTF_8.name());
        String alias = getPropertyAsString(P_ALIAS).trim();
        String type = getPropertyAsString(P_MATCH_TYPE);
        String expr = getPropertyAsString(P_EXPRESSION);
        String expected = getPropertyAsString(P_EXPECTED);
        long timeoutMs = Math.max(0, getPropertyAsLong(P_TIMEOUT, 30)) * 1000L;
        String extractPath = getPropertyAsString(P_EXTRACT).trim();
        String exprShown = expr.length() > 500 ? expr.substring(0, 500) + "...(" + expr.length() + " chars)" : expr;
        String config = getPropertyAsString(P_CONFIG);
        String details = "Match      : " + type + "\nExpression : " + exprShown + "\nExpected   : " + expected
                + "\nTimeout    : " + timeoutMs / 1000 + " s" + (extractPath.isEmpty() ? "" : "\nExtract    : " + extractPath);
        res.setSamplerData(SamplerInfo.unresolvedBlock(SamplerInfo.RECEIVE, alias, config, "consumer not available")
                + details);
        res.sampleStart();
        try {
            ConsumerRuntime rt;
            try {
                rt = KafkaProtoRegistry.consumer(config, KafkaProtoConsumerConfig::build);
                res.setSamplerData(SamplerInfo.topicBlock(SamplerInfo.RECEIVE, rt.spec(alias), config, rt.bootstrap())
                        + details);
            } catch (RuntimeException ex) {
                res.setSamplerData(SamplerInfo.unresolvedBlock(SamplerInfo.RECEIVE, alias, config,
                        String.valueOf(ex.getMessage())) + details);
                throw ex;
            }
            MessageStore store = rt.store(alias);
            Predicate<MessageStore.Received> matcher = MessageMatchers.create(type, expr, expected);
            MessageStore.SearchResult sr = store.await(matcher, timeoutMs, getPropertyAsBoolean(P_CONSUME, true),
                    () -> cancelled);
            res.sampleEnd();
            if (sr.found() != null) {
                MessageStore.Received m = sr.found();
                res.setResponseHeaders("topic: " + m.topic() + "\npartition: " + m.partition() + "\noffset: "
                        + m.offset() + "\nkey: " + (m.key() == null ? "" : m.key()) + "\ntimestamp: " + m.timestamp()
                        + "\nchecked-before-match: " + sr.checked().size() + headerLines(m.headers()));
                String var = getPropertyAsString(P_VAR).trim();
                JMeterVariables vars = JMeterContextService.getContext().getVariables();
                boolean storeVars = !var.isEmpty() && vars != null;
                if (storeVars) {
                    vars.put(var + "_key", m.key() == null ? "" : m.key());
                    vars.put(var + "_full", m.json());
                    vars.put(var + "_headers", headersJson(m.headers()));
                }
                String body = m.json();
                if (!extractPath.isEmpty()) {
                    JsonExtract.Result part;
                    try {
                        part = JsonExtract.extract(m.json(), extractPath);
                    } catch (IllegalArgumentException ex) {
                        // the message is already consumed: return it whole so it is not lost
                        LOG.warn("{}: cannot extract {} from {}[{}]@{}: {}; message: {}", getName(), extractPath,
                                m.topic(), m.partition(), m.offset(), ex.getMessage(), m.json());
                        res.setResponseData(ex.getMessage() + "\n\nWhole message:\n" + ProtoSupport.pretty(m.json()),
                                StandardCharsets.UTF_8.name());
                        res.setResponseCode("EXTRACT_FAILED");
                        res.setResponseMessage(ex.getMessage());
                        res.setSuccessful(false);
                        return res;
                    }
                    body = part.extracted();
                    LOG.info("{}: kept {} from {}[{}]@{} key={}; cut off: {}", getName(), extractPath, m.topic(),
                            m.partition(), m.offset(), m.key(), part.remainder());
                }
                res.setResponseData(isJsonContainer(body) ? ProtoSupport.pretty(body) : body,
                        StandardCharsets.UTF_8.name());
                res.setResponseCodeOK();
                res.setResponseMessage("Message found after " + sr.waitedMillis() + " ms");
                res.setSuccessful(true);
                if (storeVars) {
                    vars.put(var, keyAndMessage(m.key(), body));
                }
            } else {
                String code = sr.failure() != null ? "READER_FAILED" : sr.cancelled() ? "CANCELLED" : "TIMEOUT";
                StringBuilder sb = new StringBuilder();
                if (sr.failure() != null) {
                    sb.append("Reader failure: ").append(sr.failure()).append('\n');
                }
                sb.append("Checked ").append(sr.checked().size()).append(" non-matching message(s):\n");
                sr.checked().forEach(c -> sb.append(c).append('\n'));
                if (MessageMatchers.JSON_EQUALS.equals(type)) {
                    java.util.List<MessageStore.Received> all = store.snapshot();
                    if (!all.isEmpty()) {
                        MessageStore.Received latest = all.get(all.size() - 1);
                        sb.append("\nDifferences: expected vs latest message ").append(latest.describe())
                                .append(":\n");
                        com.kafkaproto.jmeter.common.JsonCompare.differences(expr, latest.json(), 30)
                                .forEach(d -> sb.append("  ").append(d).append('\n'));
                    }
                }
                res.setResponseData(sb.toString(), StandardCharsets.UTF_8.name());
                res.setResponseCode(code);
                res.setResponseMessage("No matching message on '" + alias + "' (" + code + ")");
                res.setSuccessful(false);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            fail(res, "INTERRUPTED", ie);
        } catch (RuntimeException ex) {
            fail(res, "ERROR", ex);
        }
        return res;
    }

    private static final Gson COMPACT = new GsonBuilder().disableHtmlEscaping().serializeNulls().create();

    /**
     * Result variable: {@code {"key": "<record key or null>", "message": <JSON value or extracted part>}}. A message
     * that is a JSON object/array is embedded as JSON, anything else as a string.
     */
    public static String keyAndMessage(String key, String message) {
        JsonObject o = new JsonObject();
        o.add("key", key == null ? JsonNull.INSTANCE : new JsonPrimitive(key));
        JsonElement msg = null;
        if (isJsonContainer(message)) {
            try {
                msg = JsonParser.parseString(message);
            } catch (RuntimeException ignored) {
                // not valid JSON - stored as a string below
            }
        }
        o.add("message", msg != null ? msg : message == null ? JsonNull.INSTANCE : new JsonPrimitive(message));
        return COMPACT.toJson(o);
    }

    /** One line {@code "\nheader <name>: <value>"} per record header, for the response headers. */
    public static String headerLines(java.util.Map<String, String> headers) {
        StringBuilder sb = new StringBuilder();
        headers.forEach((k, v) -> sb.append("\nheader ").append(k).append(": ").append(v));
        return sb.toString();
    }

    /** Headers as a JSON object, e.g. {@code {"uber-trace-id":"..."}}. */
    public static String headersJson(java.util.Map<String, String> headers) {
        JsonObject o = new JsonObject();
        headers.forEach(o::addProperty);
        return COMPACT.toJson(o);
    }

    private static boolean isJsonContainer(String s) {
        String t = s == null ? "" : s.trim();
        return t.startsWith("{") || t.startsWith("[");
    }

    private static void fail(SampleResult res, String code, Exception ex) {
        if (res.getStartTime() == 0) {
            res.sampleStart();
        }
        if (res.getEndTime() == 0) {
            res.sampleEnd();
        }
        res.setResponseCode(code);
        res.setResponseMessage(String.valueOf(ex.getMessage()));
        res.setResponseData(String.valueOf(ex), StandardCharsets.UTF_8.name());
        res.setSuccessful(false);
    }

    @Override
    public boolean interrupt() {
        cancelled = true;
        return true;
    }

    @Override
    public void setName(String name) {
        super.setName(name);
    }

    /** For subclasses/tests. */
    public TestElement self() {
        return this;
    }
}
