package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.consumer.KafkaProtoWaitSampler;
import com.kafkaproto.jmeter.gui.*;
import com.kafkaproto.jmeter.producer.KafkaProtoProducerSampler;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestElement;
import org.apache.jmeter.util.JMeterUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

class ElementsTest {

    @BeforeAll
    static void init() {
        JMeterUtils.setLocale(Locale.ENGLISH);
    }

    @Test
    void guisRoundTripProperties() {
        KafkaProtoConsumerConfigGui g = new KafkaProtoConsumerConfigGui();
        TestElement te = g.createTestElement();
        te.setProperty("kafkaproto.bootstrap", "h:443");
        te.setProperty("kafkaproto.topics", "a|b|c");
        te.setProperty("kafkaproto.password", "${__P(kafka.pass,x)}");
        g.configure(te);
        TestElement out = g.createTestElement();
        assertEquals("h:443", out.getPropertyAsString("kafkaproto.bootstrap"));
        assertEquals("a|b|c", out.getPropertyAsString("kafkaproto.topics"));
        assertEquals("${__P(kafka.pass,x)}", out.getPropertyAsString("kafkaproto.password"));
        assertEquals("SASL_SSL", out.getPropertyAsString("kafkaproto.security"));

        KafkaProtoProducerConfigGui pg = new KafkaProtoProducerConfigGui();
        assertEquals("all", pg.createTestElement().getPropertyAsString("kafkaproto.producer.acks"));

        KafkaProtoProducerSamplerGui sg = new KafkaProtoProducerSamplerGui();
        TestElement s = sg.createTestElement();
        s.setProperty(KafkaProtoProducerSampler.P_MESSAGE, "{\"a\":1}");
        sg.configure(s);
        assertEquals("{\"a\":1}", sg.createTestElement().getPropertyAsString(KafkaProtoProducerSampler.P_MESSAGE));

        KafkaProtoWaitSamplerGui wg = new KafkaProtoWaitSamplerGui();
        TestElement w = wg.createTestElement();
        assertEquals("30", w.getPropertyAsString(KafkaProtoWaitSampler.P_TIMEOUT));
    }

    @Test
    void samplersFailGracefullyWithoutConfig() {
        KafkaProtoWaitSampler w = new KafkaProtoWaitSampler();
        w.setProperty(KafkaProtoWaitSampler.P_CONFIG, "nope");
        SampleResult r = w.sample(null);
        assertFalse(r.isSuccessful());
        assertEquals("ERROR", r.getResponseCode());
        KafkaProtoProducerSampler p = new KafkaProtoProducerSampler();
        p.setProperty(KafkaProtoProducerSampler.P_CONFIG, "nope");
        assertFalse(p.sample(null).isSuccessful());
    }
}
