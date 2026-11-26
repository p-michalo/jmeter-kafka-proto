package com.kafkaproto.jmeter.common;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads a protobuf descriptor set (a {@code .desc} file made with {@code protoc --include_imports
 * --descriptor_set_out=...}) and converts between protobuf bytes and JSON.
 * <p>
 * {@code google.protobuf.Any} fields are expanded to readable JSON (with an {@code "@type"} member) as long as the
 * packed type is present in the descriptor set. The instance is immutable and thread-safe.
 */
public final class ProtoSupport {

    private static final Logger LOG = LoggerFactory.getLogger(ProtoSupport.class);
    private static final Gson PRETTY = new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();

    private final Map<String, Descriptor> messages = new LinkedHashMap<>();
    private final com.google.protobuf.TypeRegistry registry;
    private final JsonFormat.Printer compactPrinter;
    private final JsonFormat.Parser strictParser;
    private final JsonFormat.Parser lenientParser;
    private final String source;

    private ProtoSupport(FileDescriptorSet set, String source) {
        this.source = source;
        Map<String, FileDescriptor> built = new HashMap<>();
        for (com.google.protobuf.DescriptorProtos.FileDescriptorProto fp : set.getFileList()) {
            List<FileDescriptor> deps = new ArrayList<>();
            for (String dep : fp.getDependencyList()) {
                FileDescriptor d = built.get(dep);
                if (d == null) {
                    throw new IllegalArgumentException("Descriptor file " + fp.getName() + " depends on " + dep
                            + " which is not in the descriptor set. Recreate the .desc with --include_imports.");
                }
                deps.add(d);
            }
            try {
                FileDescriptor fd = FileDescriptor.buildFrom(fp, deps.toArray(new FileDescriptor[0]));
                built.put(fp.getName(), fd);
                for (Descriptor d : fd.getMessageTypes()) {
                    register(d);
                }
            } catch (DescriptorValidationException e) {
                throw new IllegalArgumentException("Invalid descriptor " + fp.getName() + ": " + e.getMessage(), e);
            }
        }
        com.google.protobuf.TypeRegistry.Builder rb = com.google.protobuf.TypeRegistry.newBuilder();
        for (FileDescriptor fd : built.values()) {
            rb.add(fd.getMessageTypes());
        }
        this.registry = rb.build();
        this.compactPrinter = JsonFormat.printer().usingTypeRegistry(registry).omittingInsignificantWhitespace();
        this.strictParser = JsonFormat.parser().usingTypeRegistry(registry);
        this.lenientParser = JsonFormat.parser().usingTypeRegistry(registry).ignoringUnknownFields();
    }

    private void register(Descriptor d) {
        messages.put(d.getFullName(), d);
        for (Descriptor nested : d.getNestedTypes()) {
            register(nested);
        }
    }

    public static ProtoSupport load(String descriptorFile) {
        if (descriptorFile == null || descriptorFile.trim().isEmpty()) {
            throw new IllegalArgumentException("Descriptor file (.desc) is not set");
        }
        Path p = ScriptPaths.resolvePath(descriptorFile);   // relative = to the .jmx folder
        try {
            return new ProtoSupport(FileDescriptorSet.parseFrom(Files.readAllBytes(p)), p.toString());
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read descriptor file " + p + ": " + e.getMessage(), e);
        }
    }

    public static ProtoSupport fromBytes(byte[] descriptorSet) throws InvalidProtocolBufferException {
        return new ProtoSupport(FileDescriptorSet.parseFrom(descriptorSet), "<memory>");
    }

    public String source() {
        return source;
    }

    public int messageTypeCount() {
        return messages.size();
    }

    /** Finds a message type by full name, e.g. {@code my.pkg.Envelope} (nested types: {@code my.pkg.Outer.Inner}). */
    public Descriptor find(String fullName) {
        return messages.get(fullName == null ? null : fullName.trim());
    }

    /** Like {@link #find} but fails with a helpful message that suggests similar type names. */
    public Descriptor require(String fullName) {
        Descriptor d = find(fullName);
        if (d != null) {
            return d;
        }
        String needle = fullName == null ? "" : fullName.substring(fullName.lastIndexOf('.') + 1).toLowerCase();
        List<String> similar = new ArrayList<>();
        for (String name : messages.keySet()) {
            if (!needle.isEmpty() && name.toLowerCase().contains(needle)) {
                similar.add(name);
                if (similar.size() >= 5) {
                    break;
                }
            }
        }
        throw new IllegalArgumentException("Message type '" + fullName + "' not found in " + source
                + (similar.isEmpty() ? "" : ". Similar: " + similar));
    }

    /**
     * Decodes protobuf bytes to compact JSON. Tries a top-level {@code google.protobuf.Any} wrapper first (the
     * packed type decides the schema), then the configured type.
     *
     * @throws InvalidProtocolBufferException when the bytes do not match the type
     */
    public String toJson(byte[] bytes, Descriptor type) throws InvalidProtocolBufferException {
        DynamicMessage msg = parseAnyWrapper(bytes);
        if (msg == null) {
            msg = DynamicMessage.parseFrom(type, bytes);
        }
        return printJson(msg);
    }

    private DynamicMessage parseAnyWrapper(byte[] bytes) {
        try {
            Any any = Any.parseFrom(bytes);
            String url = any.getTypeUrl();
            if (url.indexOf('/') > 0 && !any.getValue().isEmpty()) {
                Descriptor d = find(url.substring(url.lastIndexOf('/') + 1));
                if (d != null) {
                    return DynamicMessage.parseFrom(d, any.getValue());
                }
            }
        } catch (InvalidProtocolBufferException ignored) {
            // not an Any wrapper
        }
        return null;
    }

    private String printJson(DynamicMessage msg) throws InvalidProtocolBufferException {
        try {
            return compactPrinter.print(msg);
        } catch (InvalidProtocolBufferException e) {
            // Typically an Any field whose packed type is missing from the descriptor set.
            LOG.warn("Cannot print {} as JSON ({}); falling back to a raw representation", msg.getDescriptorForType()
                    .getFullName(), e.getMessage());
            Map<String, Object> raw = new LinkedHashMap<>();
            raw.put("_jsonConversionError", e.getMessage());
            raw.put("_type", msg.getDescriptorForType().getFullName());
            raw.put("_rawBase64", Base64.getEncoder().encodeToString(msg.toByteArray()));
            return new Gson().toJson(raw);
        }
    }

    /** Wraps undecodable bytes in JSON, so a message is never silently lost. */
    public static String undecodable(byte[] bytes, String reason) {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("_decodeError", reason);
        raw.put("_rawBase64", bytes == null ? null : Base64.getEncoder().encodeToString(bytes));
        return new Gson().toJson(raw);
    }

    /** Converts JSON to protobuf bytes of the given type. */
    public byte[] fromJson(String json, Descriptor type, boolean ignoreUnknownFields)
            throws InvalidProtocolBufferException {
        DynamicMessage.Builder b = DynamicMessage.newBuilder(type);
        (ignoreUnknownFields ? lenientParser : strictParser).merge(json, b);
        return b.build().toByteArray();
    }

    /** Re-indents compact JSON for display. Returns the input unchanged if it is not valid JSON. */
    public static String pretty(String json) {
        if (json == null) {
            return null;
        }
        try {
            JsonElement e = JsonParser.parseString(json);
            return PRETTY.toJson(e);
        } catch (RuntimeException ex) {
            return json;
        }
    }
}
