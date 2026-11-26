package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaSettings;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class SettingsTest {

    @Test
    void scramSaslSslProperties() {
        // the JDK cacerts is a real PKCS12 truststore (password changeit); the truststore is opened by toProperties()
        String cacerts = java.nio.file.Paths.get(System.getProperty("java.home"), "lib", "security", "cacerts").toString();
        KafkaSettings s = new KafkaSettings("n", "h:443", "", "", "usr", "p\"w\\d", cacerts, "changeit", "", true,
                "# c\nrequest.timeout.ms=5000\n");
        Properties p = s.toProperties();
        assertEquals("SASL_SSL", p.get("security.protocol"));
        assertEquals("SCRAM-SHA-512", p.get("sasl.mechanism"));
        assertEquals("", p.get("ssl.endpoint.identification.algorithm"));
        assertEquals("5000", p.get("request.timeout.ms"));
        assertEquals("PKCS12", p.get("ssl.truststore.type"));
        String jaas = (String) p.get("sasl.jaas.config");
        assertTrue(jaas.startsWith("org.apache.kafka.common.security.scram.ScramLoginModule required"), jaas);
        assertTrue(jaas.contains("password=\"p\\\"w\\\\d\""), jaas);
        assertFalse(s.toString().contains("p\"w"));
    }

    @Test
    void plainMechanismAndValidation() {
        KafkaSettings s = new KafkaSettings("n", "h:1", "SASL_PLAINTEXT", "PLAIN", "u", "p", "", "", "", false, "");
        assertTrue(((String) s.toProperties().get("sasl.jaas.config")).contains("PlainLoginModule"));
        assertNull(s.toProperties().get("ssl.truststore.location"));
        assertThrows(IllegalArgumentException.class,
                () -> new KafkaSettings("n", "", "", "", "", "", "", "", "", false, "").toProperties());
        assertTrue(new KafkaSettings("n", "${H}", "", "", "", "", "", "", "", false, "").hasUnresolvedVariables());
    }

    @Test
    void emptySaslCredentialsFailFast() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new KafkaSettings("c1", "h:443", "", "", "usr", "", "", "", "", false, "").toProperties());
        assertTrue(e.getMessage().contains("password is empty"), e.getMessage());
        assertTrue(e.getMessage().contains("kafka.pass"), e.getMessage());
        e = assertThrows(IllegalArgumentException.class,
                () -> new KafkaSettings("c1", "h:443", "", "", " ", "p", "", "", "", false, "").toProperties());
        assertTrue(e.getMessage().contains("user is empty"), e.getMessage());
        // no SASL, or own JAAS in extra properties: no credentials required
        assertNotNull(new KafkaSettings("c1", "h:1", "PLAINTEXT", "", "", "", "", "", "", false, "").toProperties());
        assertNotNull(new KafkaSettings("c1", "h:1", "", "", "", "", "", "", "", false,
                "sasl.jaas.config=x required;").toProperties());
    }
}
