package com.kafkaproto.jmeter.common;

import org.apache.jmeter.testelement.TestElement;

import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Connection settings shared by the consumer and producer config elements. Values are read from JMeter test
 * element properties, so {@code ${var}} and {@code ${__P(...)}} work in every field.
 */
public final class KafkaSettings {

    public static final String P_NAME = "kafkaproto.name";
    public static final String P_BOOTSTRAP = "kafkaproto.bootstrap";
    public static final String P_SECURITY = "kafkaproto.security";
    public static final String P_MECHANISM = "kafkaproto.mechanism";
    public static final String P_USER = "kafkaproto.user";
    public static final String P_PASSWORD = "kafkaproto.password";
    public static final String P_TS_LOCATION = "kafkaproto.truststore.location";
    public static final String P_TS_PASSWORD = "kafkaproto.truststore.password";
    public static final String P_TS_TYPE = "kafkaproto.truststore.type";
    public static final String P_NO_HOSTNAME_CHECK = "kafkaproto.hostname.check.disabled";
    public static final String P_EXTRA = "kafkaproto.extra";
    public static final String P_DESC = "kafkaproto.desc";
    public static final String P_TOPICS = "kafkaproto.topics";
    public static final String P_IGNORE_UNKNOWN = "kafkaproto.ignore.unknown";

    public static final String DEFAULT_NAME = "default";

    private final String name;
    private final String bootstrap;
    private final String security;
    private final String mechanism;
    private final String user;
    private final String password;
    private final String trustStoreLocation;
    private final String trustStorePassword;
    private final String trustStoreType;
    private final boolean hostnameCheckDisabled;
    private final String extra;

    public KafkaSettings(String name, String bootstrap, String security, String mechanism, String user,
                         String password, String trustStoreLocation, String trustStorePassword,
                         String trustStoreType, boolean hostnameCheckDisabled, String extra) {
        this.name = blankToDefault(name, DEFAULT_NAME);
        this.bootstrap = nz(bootstrap);
        this.security = blankToDefault(security, "SASL_SSL");
        this.mechanism = blankToDefault(mechanism, "SCRAM-SHA-512");
        this.user = nz(user);
        this.password = nz(password);
        this.trustStoreLocation = nz(trustStoreLocation);
        this.trustStorePassword = nz(trustStorePassword);
        this.trustStoreType = blankToDefault(trustStoreType, "PKCS12");
        this.hostnameCheckDisabled = hostnameCheckDisabled;
        this.extra = nz(extra);
    }

    public static KafkaSettings from(TestElement te) {
        return new KafkaSettings(
                te.getPropertyAsString(P_NAME),
                te.getPropertyAsString(P_BOOTSTRAP),
                te.getPropertyAsString(P_SECURITY),
                te.getPropertyAsString(P_MECHANISM),
                te.getPropertyAsString(P_USER),
                te.getPropertyAsString(P_PASSWORD),
                te.getPropertyAsString(P_TS_LOCATION),
                te.getPropertyAsString(P_TS_PASSWORD),
                te.getPropertyAsString(P_TS_TYPE),
                te.getPropertyAsBoolean(P_NO_HOSTNAME_CHECK),
                te.getPropertyAsString(P_EXTRA));
    }

    public String name() {
        return name;
    }

    public String bootstrap() {
        return bootstrap;
    }

    /** True when some value still contains an unresolved JMeter expression such as {@code ${VAR}}. */
    public boolean hasUnresolvedVariables() {
        for (String s : new String[]{bootstrap, user, password, trustStoreLocation, trustStorePassword, extra}) {
            if (s.contains("${")) {
                return true;
            }
        }
        return false;
    }

    /** Client properties common to consumer and producer: bootstrap, security, SASL, TLS and extra properties. */
    public Properties toProperties() {
        if (bootstrap.trim().isEmpty()) {
            throw new IllegalArgumentException("Kafka bootstrap servers are not set");
        }
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap.trim());
        p.put("security.protocol", security);
        if (security.startsWith("SASL")) {
            p.put("sasl.mechanism", mechanism);
            p.put("sasl.jaas.config", jaasConfig(mechanism, user, password));
        }
        if (security.endsWith("SSL")) {
            if (!trustStoreLocation.trim().isEmpty()) {
                checkTrustStore();
                p.put("ssl.truststore.location", ScriptPaths.resolve(trustStoreLocation));   // relative = to the .jmx folder
                p.put("ssl.truststore.password", trustStorePassword);
                p.put("ssl.truststore.type", trustStoreType);
            }
            if (hostnameCheckDisabled) {
                p.put("ssl.endpoint.identification.algorithm", "");
            }
        }
        Properties extraProps = new Properties();
        applyExtra(extraProps, extra);
        if (security.startsWith("SASL") && !extraProps.containsKey("sasl.jaas.config")) {
            // Fail fast: with an empty SCRAM password the client only logs "Empty key" and retries until timeout.
            if (user.trim().isEmpty()) {
                throw new IllegalArgumentException("Kafka '" + name + "': user is empty (required for " + security
                        + "/" + mechanism + ")");
            }
            if (password.isEmpty()) {
                throw new IllegalArgumentException("Kafka '" + name + "': password is empty (required for " + security
                        + "/" + mechanism + "). If the field uses ${__P(kafka.pass)}, define kafka.pass in "
                        + "bin/user.properties or with -Jkafka.pass=... and restart JMeter");
            }
        }
        p.putAll(extraProps);
        return p;
    }

    /**
     * Opens the truststore (SSL only) and returns its trusted certificates (subject + expiry).
     * @throws IllegalArgumentException missing file, wrong password, no certificates
     */
    public List<String> checkTrustStore() {
        if (!security.endsWith("SSL") || trustStoreLocation.trim().isEmpty()) {
            return Collections.emptyList();
        }
        return TrustStores.check(name, ScriptPaths.resolve(trustStoreLocation), trustStorePassword, trustStoreType);
    }

    /** Explains an SSL handshake failure: which truststore did not trust which bootstrap. */
    public String sslHint() {
        if (trustStoreLocation.isBlank()) {
            return " - NO TRUSTSTORE IS SET for Kafka '" + name + "' (the truststore field is empty), so the JVM default "
                    + "cacerts was used and it does not know the CA of " + bootstrap + ". Check the variable in the "
                    + "truststore field and where it comes from; " + Secrets.diagnostics();
        }
        return " - the truststore " + ScriptPaths.resolve(trustStoreLocation)
                + " does not trust the certificate of " + bootstrap + ": it must contain the CA of THIS Kafka "
                + "(are the truststores of two clusters swapped?)";
    }

    /** Applies {@code key=value} lines; blank lines and lines starting with {@code #} are ignored. */
    static void applyExtra(Properties p, String extraText) {
        int lineNo = 0;
        for (String raw : extraText.split("\\R")) {
            lineNo++;
            String line = raw.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int eq = line.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException("Extra properties line " + lineNo + ": expected key=value, got: "
                        + line);
            }
            p.put(line.substring(0, eq).trim(), line.substring(eq + 1).trim());
        }
    }

    static String jaasConfig(String mechanism, String user, String password) {
        String module = mechanism.toUpperCase().startsWith("SCRAM")
                ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                : "org.apache.kafka.common.security.plain.PlainLoginModule";
        return module + " required username=\"" + jaasEscape(user) + "\" password=\"" + jaasEscape(password) + "\";";
    }

    /** Escapes a JAAS quoted value (backslash and double quote). */
    static String jaasEscape(String s) {
        final char backslash = (char) 92;
        final char quote = (char) 34;
        StringBuilder sb = new StringBuilder(s.length() + 4);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == backslash || c == quote) {
                sb.append(backslash);
            }
            sb.append(c);
        }
        return sb.toString();
    }

    /** Human-readable summary without secrets. */
    @Override
    public String toString() {
        return "KafkaSettings{name=" + name + ", bootstrap=" + bootstrap + ", security=" + security
                + ", mechanism=" + mechanism + ", user=" + user + ", password=<" + password.length() + " chars>"
                + ", truststore=" + trustStoreLocation + "}";
    }

    private static String nz(String s) {
        return s == null ? "" : s;
    }

    private static String blankToDefault(String s, String def) {
        return s == null || s.trim().isEmpty() ? def : s.trim();
    }
}
