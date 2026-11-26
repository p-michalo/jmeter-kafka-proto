package com.kafkaproto.jmeter.common;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.UnrecoverableKeyException;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;

/**
 * Checks a truststore before Kafka uses it. Kafka only reports "Failed to construct kafka consumer" when the file
 * cannot be loaded; this gives the real reason (missing file, wrong password, no certificates) once per config.
 */
public final class TrustStores {

    private TrustStores() {
    }

    /**
     * @return one line per trusted certificate: subject and expiry date
     * @throws IllegalArgumentException with a readable reason when the truststore cannot be used
     */
    public static List<String> check(String kafkaName, String location, String password, String type) {
        String prefix = "Kafka '" + kafkaName + "': truststore " + location + " ";
        Path p = Paths.get(location);
        if (!Files.isRegularFile(p)) {
            throw new IllegalArgumentException(prefix + "not found (check the path; use / or \\\\ in JMeter variables)");
        }
        KeyStore ks;
        try {
            ks = KeyStore.getInstance(type);
        } catch (Exception e) {
            throw new IllegalArgumentException(prefix + "has an unknown type '" + type + "' (use PKCS12 or JKS)", e);
        }
        try (InputStream in = Files.newInputStream(p)) {
            ks.load(in, password == null ? null : password.toCharArray());
        } catch (IOException e) {
            if (hasCause(e, UnrecoverableKeyException.class) || String.valueOf(e.getMessage()).contains("password")) {
                throw new IllegalArgumentException(prefix + "cannot be opened: wrong truststore password ("
                        + (password == null || password.isEmpty() ? "password is empty" : password.length() + " chars")
                        + ")", e);
            }
            throw new IllegalArgumentException(prefix + "cannot be read as " + type + ": " + rootMessage(e), e);
        } catch (Exception e) {
            throw new IllegalArgumentException(prefix + "cannot be read as " + type + ": " + rootMessage(e), e);
        }
        List<String> certs = new ArrayList<>();
        List<String> others = new ArrayList<>();
        try {
            SimpleDateFormat f = new SimpleDateFormat("yyyy-MM-dd");
            for (String alias : Collections.list(ks.aliases())) {
                if (ks.isCertificateEntry(alias)) {
                    Certificate c = ks.getCertificate(alias);
                    if (c instanceof X509Certificate) {
                        X509Certificate x = (X509Certificate) c;
                        Date until = x.getNotAfter();
                        certs.add(x.getSubjectX500Principal().getName() + " (valid until " + f.format(until)
                                + (until.before(new Date()) ? " - EXPIRED" : "") + ")");
                    } else {
                        certs.add(alias + " (" + c.getType() + ")");
                    }
                } else {
                    others.add(alias);
                }
            }
        } catch (Exception e) {
            throw new IllegalArgumentException(prefix + "cannot be listed: " + rootMessage(e), e);
        }
        if (certs.isEmpty()) {
            throw new IllegalArgumentException(prefix + "contains no trusted certificates"
                    + (others.isEmpty() ? "" : " (only key entries: " + others + ")")
                    + " - import the CA with: keytool -importcert -alias ca -file ca.crt -keystore <file> -storetype "
                    + type);
        }
        return certs;
    }

    /** Messages of the whole cause chain, e.g. "Failed to construct kafka consumer <- Failed to load SSL keystore". */
    public static String causeChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        Throwable c = t;
        int depth = 0;
        while (c != null && depth++ < 8) {
            if (sb.length() > 0) {
                sb.append(" <- ");
            }
            sb.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage());
            c = c.getCause() == c ? null : c.getCause();
        }
        return sb.toString();
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (type.isInstance(c)) {
                return true;
            }
        }
        return false;
    }

    private static String rootMessage(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null && c.getCause() != c) {
            c = c.getCause();
        }
        return c.getClass().getSimpleName() + ": " + c.getMessage();
    }
}
