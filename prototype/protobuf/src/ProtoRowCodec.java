import com.google.protobuf.*;
import com.google.protobuf.Descriptors.*;
import java.math.*;
import java.time.*;
import java.util.*;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

/**
 * Converts Flink rows to and from protobuf, driven by the descriptor that {@link ProtoSchema}
 * derives. The bytes carry only field numbers, so fields of other schema versions are skipped
 * (unknown to this reader) or absent (null).
 */
public final class ProtoRowCodec {
  private final RowType rowType;
  private final Descriptor descriptor;

  ProtoRowCodec(RowType rowType, Descriptor descriptor) {
    this.rowType = rowType;
    this.descriptor = descriptor;
  }

  byte[] encode(RowData row) {
    return toMessage(row, rowType, descriptor).toByteArray();
  }

  RowData decode(byte[] bytes) throws InvalidProtocolBufferException {
    return fromMessage(DynamicMessage.parseFrom(descriptor, bytes), rowType);
  }

  private static boolean isCollection(LogicalType t) {
    return t instanceof ArrayType || t instanceof MapType || t instanceof MultisetType;
  }

  private static DynamicMessage toMessage(RowData row, RowType type, Descriptor d) {
    var b = DynamicMessage.newBuilder(d);
    for (int i = 0; i < type.getFieldCount(); i++) {
      if (row.isNullAt(i)) {
        continue; // absent: null, or the default value of a NOT NULL scalar
      }
      var fd = d.findFieldByName(ProtoSchema.fieldName(type.getFieldNames().get(i)));
      var ft = type.getTypeAt(i);
      var value = RowData.createFieldGetter(ft, i).getFieldOrNull(row);
      if (fd.isRepeated()) {
        fillRepeated(b, fd, value, ft);
      } else {
        b.setField(fd, single(value, ft, fd));
      }
    }
    return b.build();
  }

  /** The value of a singular field; a collection goes into the repeated field of its wrapper. */
  private static Object single(Object value, LogicalType t, FieldDescriptor fd) {
    if (isCollection(t)) {
      var w = DynamicMessage.newBuilder(fd.getMessageType());
      fillRepeated(w, fd.getMessageType().findFieldByNumber(1), value, t);
      return w.build();
    }
    return toProto(value, t, fd);
  }

  private static void fillRepeated(Message.Builder b, FieldDescriptor rfd, Object collection, LogicalType t) {
    if (t instanceof ArrayType at) {
      var array = (ArrayData) collection;
      var et = at.getElementType();
      var getter = ArrayData.createElementGetter(et);
      var wrapped = et.isNullable();
      for (int j = 0; j < array.size(); j++) {
        var e = getter.getElementOrNull(array, j);
        if (wrapped) {
          var w = DynamicMessage.newBuilder(rfd.getMessageType());
          if (e != null) {
            var vf = rfd.getMessageType().findFieldByNumber(1);
            w.setField(vf, single(e, et, vf));
          }
          b.addRepeatedField(rfd, w.build());
        } else {
          b.addRepeatedField(rfd, single(e, et, rfd));
        }
      }
    } else {
      var map = (MapData) collection;
      var kt = t instanceof MapType m ? m.getKeyType() : ((MultisetType) t).getElementType();
      var vt = t instanceof MapType m ? m.getValueType() : new IntType(false);
      var kg = ArrayData.createElementGetter(kt);
      var vg = ArrayData.createElementGetter(vt);
      var ed = rfd.getMessageType();
      for (int j = 0; j < map.size(); j++) {
        var e = DynamicMessage.newBuilder(ed);
        var k = kg.getElementOrNull(map.keyArray(), j);
        if (k != null) {
          e.setField(ed.findFieldByNumber(1), single(k, kt, ed.findFieldByNumber(1)));
        }
        var v = vg.getElementOrNull(map.valueArray(), j);
        if (v != null) {
          e.setField(ed.findFieldByNumber(2), single(v, vt, ed.findFieldByNumber(2)));
        }
        b.addRepeatedField(rfd, e.build());
      }
    }
  }

  private static Object toProto(Object v, LogicalType t, FieldDescriptor fd) {
    return switch (t.getTypeRoot()) {
      case BOOLEAN, INTEGER, BIGINT, FLOAT, DOUBLE -> v;
      case TINYINT -> (int) (Byte) v;
      case SMALLINT -> (int) (Short) v;
      case CHAR, VARCHAR -> v.toString();
      case BINARY, VARBINARY -> ByteString.copyFrom((byte[]) v);
      case DECIMAL -> {
        var d = ((DecimalData) v).toBigDecimal();
        var md = fd.getMessageType();
        yield DynamicMessage.newBuilder(md).setField(md.findFieldByNumber(1), ByteString.copyFrom(d.unscaledValue().toByteArray()))
            .setField(md.findFieldByNumber(2), ((DecimalType) t).getPrecision()).setField(md.findFieldByNumber(3), d.scale()).build();
      }
      case DATE -> {
        var date = LocalDate.ofEpochDay((Integer) v);
        var md = fd.getMessageType();
        yield DynamicMessage.newBuilder(md).setField(md.findFieldByNumber(1), date.getYear()).setField(md.findFieldByNumber(2), date.getMonthValue()).setField(md.findFieldByNumber(3), date.getDayOfMonth()).build();
      }
      case TIME_WITHOUT_TIME_ZONE -> {
        var time = LocalTime.ofNanoOfDay((Integer) v * 1_000_000L);
        var md = fd.getMessageType();
        yield DynamicMessage.newBuilder(md).setField(md.findFieldByNumber(1), time.getHour()).setField(md.findFieldByNumber(2), time.getMinute())
            .setField(md.findFieldByNumber(3), time.getSecond()).setField(md.findFieldByNumber(4), time.getNano()).build();
      }
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> timestamp(((TimestampData) v).toInstant());
      case TIMESTAMP_WITHOUT_TIME_ZONE -> timestamp(((TimestampData) v).toLocalDateTime().toInstant(ZoneOffset.UTC));
      case ROW -> toMessage((RowData) v, (RowType) t, fd.getMessageType());
      default -> throw new IllegalArgumentException("Unsupported type: " + t);
    };
  }

  private static Timestamp timestamp(Instant i) {
    return Timestamp.newBuilder().setSeconds(i.getEpochSecond()).setNanos(i.getNano()).build();
  }

  private static RowData fromMessage(Message m, RowType type) {
    var d = m.getDescriptorForType();
    var row = new GenericRowData(type.getFieldCount());
    for (int i = 0; i < type.getFieldCount(); i++) {
      var ft = type.getTypeAt(i);
      var fd = d.findFieldByName(ProtoSchema.fieldName(type.getFieldNames().get(i)));
      if (fd.isRepeated()) {
        row.setField(i, readRepeated(m, fd, ft));
      } else if (fd.hasPresence() && !m.hasField(fd)) {
        if (!ft.isNullable()) {
          throw new IllegalStateException("Missing value for NOT NULL column " + type.getFieldNames().get(i));
        }
      } else {
        row.setField(i, readSingle(m.getField(fd), ft));
      }
    }
    return row;
  }

  private static Object readSingle(Object v, LogicalType t) {
    if (isCollection(t)) {
      var w = (Message) v;
      return readRepeated(w, w.getDescriptorForType().findFieldByNumber(1), t);
    }
    return fromProto(v, t);
  }

  private static Object readRepeated(Message m, FieldDescriptor rfd, LogicalType t) {
    var n = m.getRepeatedFieldCount(rfd);
    if (t instanceof ArrayType at) {
      var et = at.getElementType();
      var values = new Object[n];
      for (int j = 0; j < n; j++) {
        var e = m.getRepeatedField(rfd, j);
        if (et.isNullable()) {
          var w = (Message) e;
          var vf = w.getDescriptorForType().findFieldByNumber(1);
          values[j] = w.hasField(vf) ? readSingle(w.getField(vf), et) : null;
        } else {
          values[j] = readSingle(e, et);
        }
      }
      return new GenericArrayData(values);
    }
    var kt = t instanceof MapType mt ? mt.getKeyType() : ((MultisetType) t).getElementType();
    var vt = t instanceof MapType mt ? mt.getValueType() : new IntType(false);
    var map = new LinkedHashMap<Object, Object>();
    for (int j = 0; j < n; j++) {
      var e = (Message) m.getRepeatedField(rfd, j);
      var ed = e.getDescriptorForType();
      var kf = ed.findFieldByNumber(1);
      var vf = ed.findFieldByNumber(2);
      map.put(kf.hasPresence() && !e.hasField(kf) ? null : readSingle(e.getField(kf), kt),
          vf.hasPresence() && !e.hasField(vf) ? null : readSingle(e.getField(vf), vt));
    }
    return new GenericMapData(map);
  }

  private static Object fromProto(Object v, LogicalType t) {
    return switch (t.getTypeRoot()) {
      case BOOLEAN, FLOAT, DOUBLE -> v;
      case INTEGER -> ((Number) v).intValue();
      case BIGINT -> ((Number) v).longValue();
      case TINYINT -> ((Number) v).byteValue();
      case SMALLINT -> ((Number) v).shortValue();
      case CHAR, VARCHAR -> StringData.fromString((String) v);
      case BINARY, VARBINARY -> ((ByteString) v).toByteArray();
      case DECIMAL -> {
        var m = (Message) v;
        var d = m.getDescriptorForType();
        var dt = (DecimalType) t;
        var value = new BigDecimal(new BigInteger(((ByteString) m.getField(d.findFieldByNumber(1))).toByteArray()), (Integer) m.getField(d.findFieldByNumber(3)));
        // the scale travels with the value, so a reader with another scale still gets the right number
        var result = DecimalData.fromBigDecimal(value.setScale(dt.getScale(), RoundingMode.HALF_UP), dt.getPrecision(), dt.getScale());
        if (result == null) {
          throw new IllegalStateException(value + " does not fit " + t);
        }
        yield result;
      }
      case DATE -> {
        var m = (Message) v;
        var d = m.getDescriptorForType();
        yield (int) LocalDate.of((Integer) m.getField(d.findFieldByNumber(1)), (Integer) m.getField(d.findFieldByNumber(2)), (Integer) m.getField(d.findFieldByNumber(3))).toEpochDay();
      }
      case TIME_WITHOUT_TIME_ZONE -> {
        var m = (Message) v;
        var d = m.getDescriptorForType();
        yield (int) (LocalTime.of((Integer) m.getField(d.findFieldByNumber(1)), (Integer) m.getField(d.findFieldByNumber(2)), (Integer) m.getField(d.findFieldByNumber(3)), (Integer) m.getField(d.findFieldByNumber(4))).toNanoOfDay() / 1_000_000);
      }
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> TimestampData.fromInstant(instant((Message) v));
      case TIMESTAMP_WITHOUT_TIME_ZONE -> TimestampData.fromLocalDateTime(LocalDateTime.ofInstant(instant((Message) v), ZoneOffset.UTC));
      case ROW -> fromMessage((Message) v, (RowType) t);
      default -> throw new IllegalArgumentException("Unsupported type: " + t);
    };
  }

  private static Instant instant(Message m) {
    var d = m.getDescriptorForType();
    return Instant.ofEpochSecond((Long) m.getField(d.findFieldByNumber(1)), (Integer) m.getField(d.findFieldByNumber(2)));
  }
}
