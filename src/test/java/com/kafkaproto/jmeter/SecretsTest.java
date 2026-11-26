package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.Secrets;
import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;
import org.apache.jmeter.util.JMeterUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class SecretsTest {

    @TempDir
    Path dir;

    @Test
    void fileThenJMeterPropertyThenEmpty() throws Exception {
        if (JMeterUtils.getJMeterProperties() == null) {
            Path props = Files.writeString(dir.resolve("jmeter.properties"), "");
            JMeterUtils.loadJMeterProperties(props.toString());
        }
        Path f = dir.resolve("secrets.properties");
        Files.writeString(f, "# comment\nkafka.app1.sitea.pass = p@ss,with=chars \nkafka.app1.sitea.truststore=C:/ts/sitea.p12\n");
        assertEquals("p@ss,with=chars", Secrets.get(f.toString(), "kafka.app1.sitea.pass"));
        assertEquals("C:/ts/sitea.p12", Secrets.get(f.toString(), "kafka.app1.sitea.truststore"));

        JMeterVariables vars = new JMeterVariables();
        vars.put(Secrets.FILE_VAR, f.toString());
        JMeterContextService.getContext().setVariables(vars);
        assertEquals("p@ss,with=chars", Secrets.get("kafka.app1.sitea.pass"));

        JMeterUtils.setProperty("kafka.app2.siteb.pass", "fromProperty");
        assertEquals("fromProperty", Secrets.get("kafka.app2.siteb.pass"));                                // not in file
        assertEquals("fromProperty", Secrets.get(dir.resolve("missing").toString(), "kafka.app2.siteb.pass")); // no file
        assertEquals("", Secrets.get(f.toString(), "kafka.unknown.key"));
    }
}
