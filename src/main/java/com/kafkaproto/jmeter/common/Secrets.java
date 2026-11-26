package com.kafkaproto.jmeter.common;

import org.apache.jmeter.threads.JMeterContextService;
import org.apache.jmeter.threads.JMeterVariables;
import org.apache.jmeter.util.JMeterUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Looks up passwords and other per-environment values without putting them in the .jmx:
 * <ol>
 *   <li>the properties file named by the {@code SECRETS_FILE} variable (relative paths are resolved against the
 *       folder of the .jmx; define it in the Test Plan variables so it is set before other UDVs);</li>
 *   <li>a JMeter property with the same key ({@code user.properties}, {@code -Jkey=value});</li>
 *   <li>empty string.</li>
 * </ol>
 * Usage in a UDV: {@code ${__groovy(com.kafkaproto.jmeter.common.Secrets.get('kafka.app1.sitea.pass'))}}.
 */
public final class Secrets {

    private static final Logger LOG = LoggerFactory.getLogger(Secrets.class);
    public static final String FILE_VAR = "SECRETS_FILE";

    private Secrets() {
    }

    /** Uses the file from the {@code SECRETS_FILE} variable of the current context. */
    public static String get(String key) {
        JMeterVariables vars = JMeterContextService.getContext().getVariables();
        return get(vars == null ? null : vars.get(FILE_VAR), key);
    }

    /** What the last lookup used, e.g. "C:\t\secrets.properties (found)", for error messages. */
    private static volatile String lastFile = "SECRETS_FILE not set";

    /** The secrets file of the last lookup and whether it existed. */
    public static String lastFile() {
        return lastFile;
    }

    public static String get(String file, String key) {
        if (file == null || file.isBlank()) {
            lastFile = "SECRETS_FILE not set";
        }
        if (file != null && !file.isBlank()) {
            Path p = resolve(file.trim());
            boolean exists = Files.isRegularFile(p);
            String state = p + (exists ? " (found)" : " (NOT FOUND; .jmx folder: " + ScriptPaths.baseDir() + ")");
            if (!state.equals(lastFile) && !exists) {
                LOG.warn("Secrets file {} - values come from JMeter properties instead", state);
            }
            lastFile = state;
            if (exists) {
                Properties props = new Properties();
                try (Reader r = Files.newBufferedReader(p, StandardCharsets.UTF_8)) {
                    props.load(r);
                } catch (IOException e) {
                    throw new IllegalArgumentException("Cannot read secrets file " + p + ": " + e.getMessage(), e);
                }
                fileKeys = new java.util.TreeSet<>(props.stringPropertyNames()).toString();
                String v = props.getProperty(key);
                if (v != null && !v.isBlank()) {
                    return v.trim();
                }
                if (v == null) {   // normal when the plan falls back to another key
                    LOG.info("Secrets file {}: no key '{}' - using JMeter property", p, key);
                } else {
                    LOG.warn("Secrets file {}: key '{}' has an empty value - using JMeter property", p, key);
                }
            } else {
                LOG.info("Secrets file {} not found - using JMeter property '{}'", p, key);
            }
        }
        String v = JMeterUtils.getProperty(key);
        String result = v == null ? "" : v.trim();
        if (result.isEmpty()) {
            EMPTY_KEYS.add(key);
        }
        return result;
    }

    private static final java.util.Set<String> EMPTY_KEYS = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private static volatile String fileKeys = "[]";

    /**
     * For error messages: the keys looked up without a value, and the key names (never values) in the secrets file.
     */
    public static String diagnostics() {
        return "last secrets file: " + lastFile + "; keys with no value anywhere: "
                + new java.util.TreeSet<>(EMPTY_KEYS) + "; keys in the file: " + fileKeys;
    }

    static Path resolve(String file) {
        return ScriptPaths.resolvePath(file);
    }
}
