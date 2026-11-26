package com.kafkaproto.jmeter;

import com.kafkaproto.jmeter.common.KafkaSettings;
import org.apache.jmeter.config.Arguments;
import org.apache.jmeter.config.ConfigTestElement;
import org.apache.jmeter.control.LoopController;
import org.apache.jmeter.engine.StandardJMeterEngine;
import org.apache.jmeter.engine.util.NoThreadClone;
import org.apache.jmeter.functions.Property;
import org.apache.jmeter.samplers.AbstractSampler;
import org.apache.jmeter.samplers.Entry;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.jmeter.testelement.TestPlan;
import org.apache.jmeter.testelement.TestStateListener;
import org.apache.jmeter.threads.ThreadGroup;
import org.apache.jmeter.util.JMeterUtils;
import org.apache.jorphan.collections.HashTree;
import org.apache.jorphan.collections.ListedHashTree;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Runs the real {@link StandardJMeterEngine} to check what a config element sees in {@code testStarted()}: are
 * {@code ${VAR}} from User Defined Variables / Test Plan variables and {@code ${__P(...)}} already resolved there?
 */
class EngineVariablesTest {

    static final Map<String, String> SEEN = new ConcurrentHashMap<>();

    @TempDir
    static Path home;

    @BeforeAll
    static void initJMeter() throws Exception {
        Path bin = Files.createDirectories(home.resolve("bin"));
        Path props = bin.resolve("jmeter.properties");
        // search_paths: let JMeter's class finder discover __P etc. from ApacheJMeter_functions on the test classpath
        String functionsJar = new File(Property.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                .getAbsolutePath().replace('\\', '/');
        Files.writeString(props, "search_paths=" + functionsJar + "\n");
        JMeterUtils.setJMeterHome(home.toString());
        JMeterUtils.loadJMeterProperties(props.toString());
        JMeterUtils.initLocale();
        JMeterUtils.setProperty("kafka.pass", "s3cret,with,commas");
    }

    /** Mimics the plugin's config elements: reads settings in testStarted on the engine thread. */
    public static class ProbeConfig extends ConfigTestElement implements TestStateListener, NoThreadClone {
        @Override
        public void testStarted() {
            KafkaSettings s = KafkaSettings.from(this);
            SEEN.put("start.bootstrap", s.bootstrap());
            SEEN.put("start.password", getPropertyAsString(KafkaSettings.P_PASSWORD));
            SEEN.put("start.topics", getPropertyAsString(KafkaSettings.P_TOPICS));
            SEEN.put("start.unresolved", String.valueOf(s.hasUnresolvedVariables()));
        }

        @Override
        public void testStarted(String host) {
            testStarted();
        }

        @Override
        public void testEnded() {
            SEEN.put("ended", "true");
        }

        @Override
        public void testEnded(String host) {
            testEnded();
        }
    }

    /** Records the same value seen from a sampler thread. */
    public static class ProbeSampler extends AbstractSampler {
        @Override
        public SampleResult sample(Entry e) {
            SEEN.put("thread.bootstrap", getPropertyAsString(KafkaSettings.P_BOOTSTRAP));
            SampleResult r = new SampleResult();
            r.setSuccessful(true);
            return r;
        }
    }

    @Test
    void variablesAreResolvedInTestStarted() throws Exception {
        TestPlan plan = new TestPlan("plan");
        Arguments planVars = new Arguments();
        planVars.addArgument("KAFKA_PORT", "443");
        plan.setUserDefinedVariables(planVars);

        Arguments udv = new Arguments();
        udv.setName("User Defined Variables");
        udv.addArgument("KAFKA_HOST", "bootstrap.example");
        udv.addArgument("TOPIC_txlog", "txlog|dev.orders.TransactionLog|x.TransactionLog");

        ProbeConfig cfg = new ProbeConfig();
        cfg.setName("probe");
        cfg.setProperty(KafkaSettings.P_BOOTSTRAP, "${KAFKA_HOST}:${KAFKA_PORT}");
        cfg.setProperty(KafkaSettings.P_PASSWORD, "${__P(kafka.pass)}");
        cfg.setProperty(KafkaSettings.P_TOPICS, "${TOPIC_txlog}");

        LoopController loop = new LoopController();
        loop.setLoops(1);
        loop.setFirst(true);
        loop.initialize();
        ThreadGroup tg = new ThreadGroup();
        tg.setName("tg");
        tg.setNumThreads(1);
        tg.setRampUp(0);
        tg.setSamplerController(loop);

        ProbeSampler sampler = new ProbeSampler();
        sampler.setName("probe sampler");
        sampler.setProperty(KafkaSettings.P_BOOTSTRAP, "${KAFKA_HOST}:${KAFKA_PORT}");

        HashTree tree = new ListedHashTree();
        HashTree planTree = tree.add(plan);
        planTree.add(udv);
        planTree.add(cfg);
        planTree.add(tg).add(sampler);

        StandardJMeterEngine engine = new StandardJMeterEngine();
        engine.configure(tree);
        engine.run();

        assertEquals("bootstrap.example:443", SEEN.get("start.bootstrap"));
        assertEquals("s3cret,with,commas", SEEN.get("start.password"));
        assertEquals("txlog|dev.orders.TransactionLog|x.TransactionLog", SEEN.get("start.topics"));
        assertEquals("false", SEEN.get("start.unresolved"));
        assertEquals("bootstrap.example:443", SEEN.get("thread.bootstrap"));
        assertEquals("true", SEEN.get("ended"));
    }

    /**
     * Pattern of a multi-cluster plan: ENV UDV holds per-cluster values, the second UDV derives OTHER_SITE, and config
     * fields pick the cluster with __V - all must be resolved when config elements start.
     */
    @Test
    void secondUdvAndIndirectVariablesResolveInTestStarted() throws Exception {
        SEEN.clear();
        JMeterUtils.setProperty("site", "2");
        TestPlan plan = new TestPlan("plan");
        plan.setUserDefinedVariables(new Arguments());
        Arguments env = new Arguments();
        env.setName("ENV");
        env.addArgument("SITE", "${__P(site,1)}");
        env.addArgument("APP1_BOOT", "app1.example:443");
        env.addArgument("APP2_BOOT", "app2.example:443");
        Arguments test = new Arguments();
        test.setName("TEST");
        test.addArgument("OTHER_SITE", "${__jexl3(3 - ${SITE})}");

        ProbeConfig cfg = new ProbeConfig();
        cfg.setName("probe");
        cfg.setProperty(KafkaSettings.P_BOOTSTRAP, "${__V(APP${OTHER_SITE}_BOOT)}");
        cfg.setProperty(KafkaSettings.P_PASSWORD, "${__V(APP${SITE}_BOOT)}");
        cfg.setProperty(KafkaSettings.P_TOPICS, "SITE${SITE}/other SITE${OTHER_SITE}");

        LoopController loop = new LoopController();
        loop.setLoops(1);
        loop.setFirst(true);
        loop.initialize();
        ThreadGroup tg = new ThreadGroup();
        tg.setNumThreads(1);
        tg.setSamplerController(loop);
        HashTree tree = new ListedHashTree();
        HashTree planTree = tree.add(plan);
        planTree.add(env);
        planTree.add(test);
        planTree.add(cfg);
        planTree.add(tg).add(new ProbeSampler());

        StandardJMeterEngine engine = new StandardJMeterEngine();
        engine.configure(tree);
        engine.run();

        assertEquals("app1.example:443", SEEN.get("start.bootstrap"));   // other = 1
        assertEquals("app2.example:443", SEEN.get("start.password"));    // primary = 2
        assertEquals("SITE2/other SITE1", SEEN.get("start.topics"));
    }
}
