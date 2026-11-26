package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.TrustStores;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TrustStoresTest {

    @TempDir
    static Path dir;
    static Path keyOnly;
    static Path trust;

    @BeforeAll
    static void createStores() throws Exception {
        keyOnly = dir.resolve("key-only.p12");
        trust = dir.resolve("trust.p12");
        Path crt = dir.resolve("ca.crt");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=Test CA,O=kafkaproto",
                "-validity", "30", "-keystore", keyOnly.toString(), "-storetype", "PKCS12", "-storepass", "secret1");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", crt.toString(), "-keystore", keyOnly.toString(),
                "-storetype", "PKCS12", "-storepass", "secret1");
        keytool("-importcert", "-noprompt", "-alias", "ca", "-file", crt.toString(), "-keystore", trust.toString(),
                "-storetype", "PKCS12", "-storepass", "secret2");
    }

    private static void keytool(String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(Paths.get(System.getProperty("java.home"), "bin", "keytool").toString());
        cmd.addAll(Arrays.asList(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes());
        assertEquals(0, p.waitFor(), out);
    }

    @Test
    void validTrustStoreListsCertificates() {
        List<String> certs = TrustStores.check("app1SiteA", trust.toString(), "secret2", "PKCS12");
        assertEquals(1, certs.size());
        assertTrue(certs.get(0).contains("CN=Test CA"), certs.toString());
        assertTrue(certs.get(0).contains("valid until"), certs.toString());
    }

    @Test
    void missingFile() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TrustStores.check("app1SiteA", dir.resolve("nope.p12").toString(), "x", "PKCS12"));
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
        assertTrue(e.getMessage().contains("app1SiteA"), e.getMessage());
    }

    @Test
    void wrongPassword() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TrustStores.check("app1SiteA", trust.toString(), "bad", "PKCS12"));
        assertTrue(e.getMessage().contains("wrong truststore password"), e.getMessage());
    }

    @Test
    void keyStoreInsteadOfTrustStore() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TrustStores.check("app1SiteA", keyOnly.toString(), "secret1", "PKCS12"));
        assertTrue(e.getMessage().contains("contains no trusted certificates"), e.getMessage());
        assertTrue(e.getMessage().contains("keytool -importcert"), e.getMessage());
    }

    @Test
    void settingsFailFastAndHint() {
        KafkaSettings bad = new KafkaSettings("app2SiteA", "host:443", "SASL_SSL", "SCRAM-SHA-512", "u", "p",
                trust.toString(), "bad", "PKCS12", true, "");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, bad::toProperties);
        assertTrue(e.getMessage().contains("wrong truststore password"), e.getMessage());

        KafkaSettings ok = new KafkaSettings("app2SiteA", "host:443", "SASL_SSL", "SCRAM-SHA-512", "u", "p",
                trust.toString(), "secret2", "PKCS12", true, "");
        assertEquals(trust.toString(), ok.toProperties().getProperty("ssl.truststore.location"));
        assertTrue(ok.sslHint().contains("host:443") && ok.sslHint().contains(trust.toString()), ok.sslHint());
    }

    @Test
    void causeChainShowsRootCause() {
        Exception e = new RuntimeException("Failed to construct kafka consumer",
                new IllegalStateException("Failed to load SSL keystore", new java.io.IOException("bad file")));
        assertEquals("RuntimeException: Failed to construct kafka consumer <- IllegalStateException: Failed to load "
                + "SSL keystore <- IOException: bad file", TrustStores.causeChain(e));
    }
}
