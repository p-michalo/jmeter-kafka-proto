package com.kafkaproto.jmeter.consumer;

import com.kafkaproto.jmeter.common.JsonCompare;
import com.kafkaproto.jmeter.common.JsonDisplay;
import com.kafkaproto.jmeter.common.KafkaProtoRegistry;
import com.kafkaproto.jmeter.common.SamplerInfo;
import org.apache.jmeter.samplers.AbstractSampler;
import org.apache.jmeter.samplers.Entry;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Sampler: shows the last N messages currently on a topic (like {@code kcat -C -o-N -cN -e}), decoded to JSON with
 * long strings shortened, and optionally compares each of them with an expected JSON held in a variable.
 * It never waits for new messages and does not consume anything from the Wait sampler's store.
 */
public class KafkaProtoLastMessagesSampler extends AbstractSampler {

    private static final long serialVersionUID = 1L;

    public static final String P_CONFIG = "kafkaproto.last.config";
    public static final String P_ALIAS = "kafkaproto.last.alias";
    public static final String P_COUNT = "kafkaproto.last.count";
    public static final String P_MAX_STRING = "kafkaproto.last.max.string.chars";
    public static final String P_EXPECTED_VAR = "kafkaproto.last.expected.variable";
    public static final String P_VAR = "kafkaproto.last.result.variable";
    public static final String P_TIMEOUT = "kafkaproto.last.timeout.seconds";

    public static final String DEFAULT_VAR = "last";

    @Override
    public SampleResult sample(Entry e) {
        SampleResult res = new SampleResult();
        res.setSampleLabel(getName());
        res.setDataType(SampleResult.TEXT);
        res.setDataEncoding(StandardCharsets.UTF_8.name());
        String alias = getPropertyAsString(P_ALIAS).trim();
        int count = Math.max(1, getPropertyAsInt(P_COUNT, 2));
        int maxString = getPropertyAsInt(P_MAX_STRING, 200);
        String expectedVar = getPropertyAsString(P_EXPECTED_VAR).trim();
        String var = getPropertyAsString(P_VAR).trim();
        long timeoutMs = Math.max(1, getPropertyAsLong(P_TIMEOUT, 30)) * 1000L;
        JMeterVariables vars = JMeterContextService.getContext().getVariables();
        String expected = expectedVar.isEmpty() || vars == null ? null : vars.get(expectedVar);
        String config = getPropertyAsString(P_CONFIG);
        String details = "Last N     : " + count
                + (expectedVar.isEmpty() ? "" : "\nCompare to : ${" + expectedVar + "}"
                + (expected == null ? " (variable not set!)" : ""));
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
            List<MessageStore.Received> last = rt.lastMessages(alias, count, timeoutMs);
            res.sampleEnd();
            StringBuilder sb = new StringBuilder();
            sb.append("Topic ").append(rt.spec(alias).topic()).append(" - last ").append(last.size())
                    .append(" of requested ").append(count).append(" (oldest first)\n\n");
            String latestEquals = "";
            for (int i = 0; i < last.size(); i++) {
                MessageStore.Received m = last.get(i);
                sb.append("[").append(i + 1).append('/').append(last.size()).append("] partition ")
                        .append(m.partition()).append(" offset ").append(m.offset()).append(" timestamp ")
                        .append(Instant.ofEpochMilli(m.timestamp())).append("\nKey: ")
                        .append(m.key() == null ? "<null>" : m.key())
                        .append(m.headers().isEmpty() ? "" : "\nHeaders: " + m.headers()).append("\nValue (")
                        .append(m.json().length()).append(" JSON chars):\n")
                        .append(JsonDisplay.shorten(m.json(), maxString)).append('\n');
                if (expected != null) {
                    List<String> diff = JsonCompare.differences(expected, m.json(), 20);
                    String eq = diff.isEmpty() ? "true" : "false";
                    sb.append(diff.isEmpty() ? "==> EQUALS ${" + expectedVar + "}\n"
                            : "==> DIFFERS from ${" + expectedVar + "}:\n");
                    diff.forEach(d -> sb.append("    ").append(d).append('\n'));
                    if (vars != null && !var.isEmpty()) {
                        vars.put(var + "_" + (i + 1) + "_equals", eq);
                    }
                    if (i == last.size() - 1) {
                        latestEquals = "; latest equals expected: " + eq;
                    }
                }
                sb.append("--\n");
                if (vars != null && !var.isEmpty()) {
                    vars.put(var + "_" + (i + 1), KafkaProtoWaitSampler.keyAndMessage(m.key(), m.json()));
                }
            }
            if (vars != null && !var.isEmpty()) {
                vars.put(var + "_count", String.valueOf(last.size()));
            }
            res.setResponseData(sb.toString(), StandardCharsets.UTF_8.name());
            res.setResponseCodeOK();
            res.setResponseMessage(last.size() + " message(s)" + latestEquals);
            res.setSuccessful(true);
        } catch (RuntimeException ex) {
            if (res.getEndTime() == 0) {
                res.sampleEnd();
            }
            res.setResponseCode("ERROR");
            res.setResponseMessage(String.valueOf(ex.getMessage()));
            res.setResponseData(String.valueOf(ex), StandardCharsets.UTF_8.name());
            res.setSuccessful(false);
        }
        return res;
    }
}
