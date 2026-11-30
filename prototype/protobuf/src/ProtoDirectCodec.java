import com.google.protobuf.*;
import com.google.protobuf.Descriptors.*;
import java.io.*;
import java.math.*;
import java.util.*;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

/**
 * Writes and reads the same bytes as {@link ProtoRowCodec}, but straight from and to RowData with
 * CodedOutputStream and CodedInputStream, without building messages. Benchmark only: covers
 * scalars, DECIMAL, TIMESTAMP_LTZ, ROW and arrays of NOT NULL rows.
 */
public final class ProtoDirectCodec {
  private record Field(int index, int number, LogicalType type, Descriptor message, Field[] nested) {}

  private final Field[] fields;
  private final RowType rowType;

  ProtoDirectCodec(RowType rowType, Descriptor d) {
    this.rowType = rowType;
    this.fields = plan(rowType, d);
  }

  private static Field[] plan(RowType t, Descriptor d) {
    var out = new ArrayList<Field>();
    for (int i = 0; i < t.getFieldCount(); i++) {
      var fd = d.findFieldByName(ProtoSchema.fieldName(t.getFieldNames().get(i)));
      var ft = t.getTypeAt(i);
      Field[] nested = null;
      if (ft instanceof RowType rt) {
        nested = plan(rt, fd.getMessageType());
      } else if (ft instanceof ArrayType at && at.getElementType() instanceof RowType rt) {
        nested = plan(rt, fd.getMessageType());
      }
      out.add(new Field(i, fd.getNumber(), ft, fd.getType() == FieldDescriptor.Type.MESSAGE ? fd.getMessageType() : null, nested));
    }
    out.sort(Comparator.comparingInt(Field::number)); // protobuf writes fields in number order
    return out.toArray(Field[]::new);
  }

  byte[] encode(RowData row) throws IOException {
    var bytes = new ByteArrayOutputStream(128);
    var out = CodedOutputStream.newInstance(bytes);
    write(out, row, fields);
    out.flush();
    return bytes.toByteArray();
  }

  private static byte[] message(RowData row, Field[] fields) throws IOException {
    var bytes = new ByteArrayOutputStream(64);
    var out = CodedOutputStream.newInstance(bytes);
    write(out, row, fields);
    out.flush();
    return bytes.toByteArray();
  }

  private static void write(CodedOutputStream out, RowData row, Field[] fields) throws IOException {
    for (var f : fields) {
      if (row.isNullAt(f.index)) {
        continue;
      }
      var optional = f.type.isNullable(); // proto3 optional: written even when it holds the default value
      int n = f.number;
      switch (f.type.getTypeRoot()) {
        case BOOLEAN -> { var v = row.getBoolean(f.index); if (v || optional) out.writeBool(n, v); }
        case INTEGER -> { var v = row.getInt(f.index); if (v != 0 || optional) out.writeInt32(n, v); }
        case BIGINT -> { var v = row.getLong(f.index); if (v != 0 || optional) out.writeInt64(n, v); }
        case DOUBLE -> { var v = row.getDouble(f.index); if (Double.doubleToRawLongBits(v) != 0 || optional) out.writeDouble(n, v); }
        case VARCHAR, CHAR -> { var v = row.getString(f.index).toBytes(); if (v.length > 0 || optional) out.writeByteArray(n, v); }
        case DECIMAL -> {
          var dt = (DecimalType) f.type;
          var d = row.getDecimal(f.index, dt.getPrecision(), dt.getScale()).toBigDecimal();
          var bytes = new ByteArrayOutputStream(16);
          var m = CodedOutputStream.newInstance(bytes);
          var unscaled = d.unscaledValue().toByteArray();
          m.writeByteArray(1, unscaled);
          if (dt.getPrecision() != 0) m.writeUInt32(2, dt.getPrecision());
          if (d.scale() != 0) m.writeInt32(3, d.scale());
          m.flush();
          out.writeByteArray(n, bytes.toByteArray());
        }
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
          var ts = row.getTimestamp(f.index, ((LocalZonedTimestampType) f.type).getPrecision());
          long millis = ts.getMillisecond();
          long seconds = Math.floorDiv(millis, 1000);
          int nanos = (int) Math.floorMod(millis, 1000) * 1_000_000 + ts.getNanoOfMillisecond();
          int size = (seconds != 0 ? CodedOutputStream.computeInt64Size(1, seconds) : 0) + (nanos != 0 ? CodedOutputStream.computeInt32Size(2, nanos) : 0);
          out.writeTag(n, WireFormat.WIRETYPE_LENGTH_DELIMITED);
          out.writeUInt32NoTag(size);
          if (seconds != 0) out.writeInt64(1, seconds);
          if (nanos != 0) out.writeInt32(2, nanos);
        }
        case ROW -> out.writeByteArray(n, message(row.getRow(f.index, ((RowType) f.type).getFieldCount()), f.nested));
        case ARRAY -> {
          var array = row.getArray(f.index);
          var et = (RowType) ((ArrayType) f.type).getElementType();
          for (int j = 0; j < array.size(); j++) {
            out.writeByteArray(n, message(array.getRow(j, et.getFieldCount()), f.nested));
          }
        }
        default -> throw new UnsupportedOperationException(f.type.toString());
      }
    }
  }

  RowData decode(byte[] bytes) throws IOException {
    return read(CodedInputStream.newInstance(bytes), rowType, fields);
  }

  private static RowData read(CodedInputStream in, RowType type, Field[] fields) throws IOException {
    var row = new GenericRowData(type.getFieldCount());
    var byNumber = new HashMap<Integer, Field>(); // a real codec would index by number once
    for (var f : fields) {
      byNumber.put(f.number, f);
    }
    List<Object>[] arrays = null;
    while (true) {
      int tag = in.readTag();
      if (tag == 0) break;
      var f = byNumber.get(WireFormat.getTagFieldNumber(tag));
      if (f == null) { in.skipField(tag); continue; }
      switch (f.type.getTypeRoot()) {
        case BOOLEAN -> row.setField(f.index, in.readBool());
        case INTEGER -> row.setField(f.index, in.readInt32());
        case BIGINT -> row.setField(f.index, in.readInt64());
        case DOUBLE -> row.setField(f.index, in.readDouble());
        case VARCHAR, CHAR -> row.setField(f.index, StringData.fromBytes(in.readByteArray()));
        case DECIMAL -> {
          var dt = (DecimalType) f.type;
          var m = CodedInputStream.newInstance(in.readByteArray());
          byte[] unscaled = new byte[0]; int scale = 0;
          for (int t = m.readTag(); t != 0; t = m.readTag()) {
            switch (WireFormat.getTagFieldNumber(t)) { case 1 -> unscaled = m.readByteArray(); case 3 -> scale = m.readInt32(); default -> m.skipField(t); }
          }
          row.setField(f.index, DecimalData.fromBigDecimal(new BigDecimal(new BigInteger(unscaled), scale).setScale(dt.getScale(), RoundingMode.HALF_UP), dt.getPrecision(), dt.getScale()));
        }
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
          int limit = in.pushLimit(in.readRawVarint32());
          long seconds = 0; int nanos = 0;
          for (int t = in.readTag(); t != 0; t = in.readTag()) {
            switch (WireFormat.getTagFieldNumber(t)) { case 1 -> seconds = in.readInt64(); case 2 -> nanos = in.readInt32(); default -> in.skipField(t); }
          }
          in.popLimit(limit);
          row.setField(f.index, TimestampData.fromEpochMillis(seconds * 1000 + nanos / 1_000_000, nanos % 1_000_000));
        }
        case ROW -> {
          int limit = in.pushLimit(in.readRawVarint32());
          row.setField(f.index, read(in, (RowType) f.type, f.nested));
          in.popLimit(limit);
        }
        case ARRAY -> {
          if (arrays == null) arrays = new List[type.getFieldCount()];
          if (arrays[f.index] == null) arrays[f.index] = new ArrayList<>();
          int limit = in.pushLimit(in.readRawVarint32());
          arrays[f.index].add(read(in, (RowType) ((ArrayType) f.type).getElementType(), f.nested));
          in.popLimit(limit);
        }
        default -> throw new UnsupportedOperationException(f.type.toString());
      }
    }
    for (var f : fields) { // defaults of absent NOT NULL scalars, empty NOT NULL arrays
      if (row.isNullAt(f.index) && !f.type.isNullable()) {
        row.setField(f.index, switch (f.type.getTypeRoot()) {
          case BOOLEAN -> false; case INTEGER -> 0; case BIGINT -> 0L; case DOUBLE -> 0.0; case VARCHAR, CHAR -> StringData.fromString("");
          case ARRAY -> new GenericArrayData(arrays != null && arrays[f.index] != null ? arrays[f.index].toArray() : new Object[0]);
          default -> throw new IllegalStateException("Missing value for NOT NULL field " + f.number); });
      }
    }
    return row;
  }
}
