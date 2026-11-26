package com.kafkaproto.jmeter;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.kafkaproto.jmeter.common.ProtoSupport;

/** Builds an in-memory descriptor set: Envelope{id, Any payload}, Payload{name, n}. */
public final class TestProto {

    public static final String ENVELOPE = "test.pkg.Envelope";
    public static final String PAYLOAD = "test.pkg.Payload";

    private TestProto() {
    }

    public static ProtoSupport support() throws Exception {
        FileDescriptorProto any = com.google.protobuf.Any.getDescriptor().getFile().toProto();
        FileDescriptorProto file = FileDescriptorProto.newBuilder()
                .setName("test.proto").setPackage("test.pkg").setSyntax("proto3")
                .addDependency("google/protobuf/any.proto")
                .addMessageType(DescriptorProto.newBuilder().setName("Envelope")
                        .addField(field("id", 1, FieldDescriptorProto.Type.TYPE_STRING, null))
                        .addField(field("payload", 2, FieldDescriptorProto.Type.TYPE_MESSAGE, ".google.protobuf.Any")))
                .addMessageType(DescriptorProto.newBuilder().setName("Payload")
                        .addField(field("name", 1, FieldDescriptorProto.Type.TYPE_STRING, null))
                        .addField(field("n", 2, FieldDescriptorProto.Type.TYPE_INT32, null)))
                .build();
        return ProtoSupport.fromBytes(FileDescriptorSet.newBuilder().addFile(any).addFile(file).build().toByteArray());
    }

    private static FieldDescriptorProto field(String name, int number, FieldDescriptorProto.Type type, String typeName) {
        FieldDescriptorProto.Builder b = FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setType(type).setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL).setJsonName(name);
        if (typeName != null) {
            b.setTypeName(typeName);
        }
        return b.build();
    }
}
