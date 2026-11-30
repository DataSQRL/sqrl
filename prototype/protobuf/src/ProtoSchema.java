import com.google.protobuf.DescriptorProtos.*;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.Descriptors.*;
import com.google.protobuf.TimestampProto;
import java.util.*;
import org.apache.flink.table.types.logical.*;

/**
 * Derives a protobuf schema from a Flink row type. Field numbers are kept by column path across
 * versions, so a schema can evolve without a registry: the previous numbers come from the mutation
 * database. Removed fields become reserved and are never reused.
 */
public final class ProtoSchema {
  static final String PACKAGE = "sqrl.gen";
  final Map<String, Integer> numbers; // column path -> field number, the history
  private final Map<String, DescriptorProto.Builder> messages = new LinkedHashMap<>();
  final FileDescriptor file;
  final Descriptor root;

  ProtoSchema(RowType rowType, Map<String, Integer> previousNumbers) {
    numbers = new TreeMap<>(previousNumbers);
    message("Record", rowType);
    var proto = FileDescriptorProto.newBuilder().setName("sqrl_record.proto").setPackage(PACKAGE).setSyntax("proto3")
        .addDependency("google/protobuf/timestamp.proto")
        .addMessageType(simple("Decimal", "value", Type.TYPE_BYTES, "precision", Type.TYPE_UINT32, "scale", Type.TYPE_INT32)) // confluent.type.Decimal
        .addMessageType(simple("Date", "year", Type.TYPE_INT32, "month", Type.TYPE_INT32, "day", Type.TYPE_INT32)) // google.type.Date
        .addMessageType(simple("TimeOfDay", "hours", Type.TYPE_INT32, "minutes", Type.TYPE_INT32, "seconds", Type.TYPE_INT32, "nanos", Type.TYPE_INT32)); // google.type.TimeOfDay
    messages.values().forEach(m -> proto.addMessageType(m.build()));
    try {
      file = FileDescriptor.buildFrom(proto.build(), new FileDescriptor[] {TimestampProto.getDescriptor()});
    } catch (DescriptorValidationException e) {
      throw new IllegalArgumentException(e);
    }
    root = file.findMessageTypeByName("Record");
  }

  /** The schema as it travels in the plan, for Flink and for the server. */
  byte[] serialized() {
    return FileDescriptorSet.newBuilder().addFile(TimestampProto.getDescriptor().toProto()).addFile(file.toProto()).build().toByteArray();
  }

  static Descriptor parse(byte[] serialized) throws Exception {
    var set = FileDescriptorSet.parseFrom(serialized);
    var timestamp = FileDescriptor.buildFrom(set.getFile(0), new FileDescriptor[0]);
    return FileDescriptor.buildFrom(set.getFile(1), new FileDescriptor[] {timestamp}).findMessageTypeByName("Record");
  }

  static String fieldName(String column) {
    var name = column.replaceAll("[^A-Za-z0-9_]", "_");
    return Character.isDigit(name.charAt(0)) ? "_" + name : name; // the wire only carries numbers
  }

  private static boolean isCollection(LogicalType t) {
    return t instanceof ArrayType || t instanceof MapType || t instanceof MultisetType;
  }

  private String message(String name, RowType rowType) {
    var msg = DescriptorProto.newBuilder().setName(name);
    messages.put(name, msg);
    var present = new HashSet<String>();
    for (var field : rowType.getFields()) {
      var path = name + "." + field.getName();
      present.add(path);
      var builder = FieldDescriptorProto.newBuilder().setName(fieldName(field.getName())).setNumber(number(name, path));
      single(msg, builder, field.getType(), name + "_" + fieldName(field.getName()));
      msg.addField(builder);
    }
    // removed fields keep their numbers reserved, so they are never reused
    numbers.entrySet().stream()
        .filter(e -> e.getKey().startsWith(name + ".") && e.getKey().indexOf('.', name.length() + 1) < 0 && !present.contains(e.getKey()))
        .forEach(e -> msg.addReservedRange(DescriptorProto.ReservedRange.newBuilder().setStart(e.getValue()).setEnd(e.getValue() + 1)));
    return "." + PACKAGE + "." + name;
  }

  /**
   * A field that holds one value of the type: a NOT NULL collection is a repeated field, a
   * nullable one a wrapper message, since a repeated field cannot tell null from empty. A nullable
   * scalar is proto3 'optional'; messages always have presence.
   */
  private void single(DescriptorProto.Builder owner, FieldDescriptorProto.Builder b, LogicalType t, String name) {
    if (isCollection(t)) {
      if (t.isNullable()) {
        setType(b, list(name + "_List", t));
      } else {
        repeated(b, t, name);
      }
    } else {
      setType(b, t, name);
      if (t.isNullable() && b.getType() != Type.TYPE_MESSAGE) {
        optional(owner, b);
      }
    }
  }

  /** Makes the field repeated, holding the elements (or map entries) of the collection type. */
  private void repeated(FieldDescriptorProto.Builder b, LogicalType t, String name) {
    b.setLabel(Label.LABEL_REPEATED);
    if (t instanceof ArrayType array) {
      var element = array.getElementType();
      if (element.isNullable()) {
        setType(b, wrapper(name + "_Element", element)); // a repeated field cannot hold null
      } else if (isCollection(element)) {
        setType(b, list(name + "_Item", element)); // a repeated field cannot hold repeated values
      } else {
        setType(b, element, name + "_Value");
      }
    } else {
      var key = t instanceof MapType m ? m.getKeyType() : ((MultisetType) t).getElementType();
      var value = t instanceof MapType m ? m.getValueType() : new IntType(false);
      var entry = DescriptorProto.newBuilder().setName(name + "_Entry");
      messages.put(name + "_Entry", entry);
      if (isCollection(key)) {
        throw new IllegalArgumentException("Unsupported map key type for protobuf: " + key);
      }
      var k = FieldDescriptorProto.newBuilder().setName("key").setNumber(1);
      single(entry, k, key, name + "_key");
      var v = FieldDescriptorProto.newBuilder().setName("value").setNumber(2);
      single(entry, v, value, name + "_value");
      entry.addField(k).addField(v);
      setType(b, "." + PACKAGE + "." + name + "_Entry");
    }
  }

  private String list(String name, LogicalType collection) {
    var msg = DescriptorProto.newBuilder().setName(name);
    messages.put(name, msg);
    var value = FieldDescriptorProto.newBuilder().setName("value").setNumber(1);
    repeated(value, collection, name);
    msg.addField(value);
    return "." + PACKAGE + "." + name;
  }

  private String wrapper(String name, LogicalType element) {
    var msg = DescriptorProto.newBuilder().setName(name);
    messages.put(name, msg);
    var value = FieldDescriptorProto.newBuilder().setName("value").setNumber(1);
    single(msg, value, element, name);
    msg.addField(value);
    return "." + PACKAGE + "." + name;
  }

  private static void setType(FieldDescriptorProto.Builder b, String messageType) {
    b.setType(Type.TYPE_MESSAGE).setTypeName(messageType);
  }

  private void setType(FieldDescriptorProto.Builder b, LogicalType type, String nestedName) {
    switch (type.getTypeRoot()) {
      case BOOLEAN -> b.setType(Type.TYPE_BOOL);
      case TINYINT, SMALLINT, INTEGER -> b.setType(Type.TYPE_INT32);
      case BIGINT -> b.setType(Type.TYPE_INT64);
      case FLOAT -> b.setType(Type.TYPE_FLOAT);
      case DOUBLE -> b.setType(Type.TYPE_DOUBLE);
      case CHAR, VARCHAR -> b.setType(Type.TYPE_STRING);
      case BINARY, VARBINARY -> b.setType(Type.TYPE_BYTES);
      case DECIMAL -> setType(b, "." + PACKAGE + ".Decimal");
      case DATE -> setType(b, "." + PACKAGE + ".Date");
      case TIME_WITHOUT_TIME_ZONE -> setType(b, "." + PACKAGE + ".TimeOfDay");
      case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> setType(b, ".google.protobuf.Timestamp");
      case ROW -> setType(b, message(nestedName, (RowType) type));
      default -> throw new IllegalArgumentException("Unsupported type for protobuf: " + type);
    }
  }

  /** proto3 'optional': explicit presence through a synthetic oneof. */
  private static void optional(DescriptorProto.Builder msg, FieldDescriptorProto.Builder field) {
    field.setProto3Optional(true).setOneofIndex(msg.getOneofDeclCount());
    msg.addOneofDecl(OneofDescriptorProto.newBuilder().setName("_" + field.getName()));
  }

  private int number(String message, String path) {
    return numbers.computeIfAbsent(path, p -> 1 + numbers.entrySet().stream()
        .filter(e -> e.getKey().startsWith(message + ".") && e.getKey().indexOf('.', message.length() + 1) < 0)
        .mapToInt(Map.Entry::getValue).max().orElse(0));
  }

  private static DescriptorProto simple(String name, Object... fields) {
    var b = DescriptorProto.newBuilder().setName(name);
    for (int i = 0; i < fields.length; i += 2) {
      b.addField(FieldDescriptorProto.newBuilder().setName((String) fields[i]).setNumber(i / 2 + 1).setType((Type) fields[i + 1]));
    }
    return b.build();
  }
}
