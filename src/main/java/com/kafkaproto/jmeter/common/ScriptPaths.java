package com.kafkaproto.jmeter.common;

import org.apache.jmeter.services.FileServer;

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * File paths in a test plan: an absolute path is used as it is, a relative one is relative to the folder of the
 * .jmx file (JMeter's base dir), not to the folder JMeter was started from. Both / and \ work on Windows.
 * Usable from JSR223/__groovy: {@code com.kafkaproto.jmeter.common.ScriptPaths.resolve(vars.get('MSG_DIR'))}.
 */
public final class ScriptPaths {

    private ScriptPaths() {
    }

    /** Absolute, normalized path; blank stays blank. */
    public static String resolve(String path) {
        if (path == null || path.trim().isEmpty()) {
            return path == null ? "" : path.trim();
        }
        return resolvePath(path.trim()).toString();
    }

    /** Like {@link #resolve(String)} but as a file. */
    public static java.io.File file(String path) {
        return new java.io.File(resolve(path));
    }

    /** Like {@link #resolve(String)}; the path must not be blank. */
    public static Path resolvePath(String path) {
        Path p = Paths.get(path.trim());
        if (p.isAbsolute()) {
            return p.normalize();
        }
        String base = baseDir();
        return (base == null ? p.toAbsolutePath() : Paths.get(base).resolve(p)).normalize();
    }

    /** Folder of the running/opened .jmx, or null when JMeter has none (e.g. unit tests). */
    public static String baseDir() {
        try {
            String base = FileServer.getFileServer().getBaseDir();
            return base == null || base.isEmpty() ? null : base;
        } catch (RuntimeException | LinkageError e) {
            return null;
        }
    }
}
