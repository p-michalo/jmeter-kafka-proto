package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaSettings;
import com.kafkaproto.jmeter.common.ProtoSupport;
import com.kafkaproto.jmeter.common.ScriptPaths;
import org.apache.jmeter.services.FileServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.*;

/** Paths from the plan: absolute as they are, relative to the folder of the .jmx. */
class ScriptPathsTest {

    @TempDir
    Path dir;

    @AfterEach
    void resetBase() {
        FileServer.getFileServer().resetBase();
    }

    private Path useScriptIn(Path folder) throws Exception {
        Files.createDirectories(folder);
        File jmx = folder.resolve("plan.jmx").toFile();
        FileServer.getFileServer().setBaseForScript(jmx);
        return folder;
    }

    @Test
    void absoluteRelativeAndParent() throws Exception {
        Path base = useScriptIn(dir.resolve("tests"));
        assertEquals(base.resolve("messages").toString(), ScriptPaths.resolve("messages"));
        assertEquals(base.resolve("messages").toString(), ScriptPaths.resolve("./messages/"));
        assertEquals(dir.resolve("model.desc").toString(), ScriptPaths.resolve("../model.desc"));
        assertEquals(base.resolve("a").resolve("b.p12").toString(), ScriptPaths.resolve("a\\b.p12"));
        String abs = dir.resolve("x").resolve("y.desc").toString();
        assertEquals(abs, ScriptPaths.resolve(abs));
        assertEquals(abs, ScriptPaths.resolve(abs.replace('\\', '/')));
        assertEquals("", ScriptPaths.resolve("  "));
        assertEquals("", ScriptPaths.resolve(null));
    }

    @Test
    void emptyTrustStoreHintNamesSecretsFile() throws Exception {
        Path base = useScriptIn(dir.resolve("jmx"));
        assertEquals("", com.kafkaproto.jmeter.common.Secrets.get("secrets.properties", "kafka.sitea.truststore.none"));
        KafkaSettings s = new KafkaSettings("app1SiteA", "h:443", "SASL_SSL", "SCRAM-SHA-512", "u", "p", "", "", "",
                true, "");
        String hint = s.sslHint();
        assertTrue(hint.contains("NO TRUSTSTORE IS SET for Kafka 'app1SiteA'"), hint);
        assertTrue(hint.contains(base.resolve("secrets.properties") + " (NOT FOUND; .jmx folder: " + base), hint);

        Files.writeString(base.resolve("secrets.properties"),
                "kafka.sitea.truststore=C:/certs/sitea.p12\nkafka.app1.sitea.pass=SECRETVALUE\nkafka.siteb.truststore=\n");
        assertEquals("C:/certs/sitea.p12", com.kafkaproto.jmeter.common.Secrets.get("secrets.properties", "kafka.sitea.truststore"));
        assertEquals("", com.kafkaproto.jmeter.common.Secrets.get("secrets.properties", "kafka.siteb.truststore"));
        hint = s.sslHint();
        assertTrue(hint.contains(base.resolve("secrets.properties") + " (found)"), hint);
        assertTrue(hint.contains("kafka.siteb.truststore"), hint);
        assertTrue(hint.contains("keys in the file: [kafka.app1.sitea.pass, kafka.sitea.truststore, kafka.siteb.truststore]"), hint);
        assertFalse(hint.contains("SECRETVALUE"), hint);
    }

    @Test
    void descriptorAndTrustStoreRelativeToJmx() throws Exception {
        Path base = useScriptIn(dir.resolve("plan"));
        Files.copy(Paths.get(System.getProperty("java.home"), "lib", "security", "cacerts"), base.resolve("ts.p12"));
        KafkaSettings s = new KafkaSettings("n", "h:443", "SASL_SSL", "SCRAM-SHA-512", "u", "p", "ts.p12", "changeit",
                "PKCS12", true, "");
        assertEquals(base.resolve("ts.p12").toString(), s.toProperties().getProperty("ssl.truststore.location"));
        assertFalse(s.checkTrustStore().isEmpty());

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ProtoSupport.load("none.desc"));
        assertTrue(e.getMessage().contains(base.resolve("none.desc").toString()), e.getMessage());
    }
}
