import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.Conversion;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;

/** Avro data model whose records are the Maps that GraphQL reads and writes. */
final class AvroMapCodec extends GenericData {

  private static final Conversions.DecimalConversion DECIMAL = new Conversions.DecimalConversion();

  private final GenericDatumWriter<Object> writer;
  private final GenericDatumReader<Object> reader;

  AvroMapCodec(String schemaJson) {
    var schema = new Schema.Parser().parse(schemaJson);
    setFastReaderEnabled(false); // the fast reader bypasses newRecord/setField
    addLogicalTypeConversion(new DateConversion());
    addLogicalTypeConversion(new TimeConversion());
    addLogicalTypeConversion(new TimestampConversion("timestamp-millis"));
    addLogicalTypeConversion(new TimestampConversion("local-timestamp-millis"));
    addLogicalTypeConversion(new RoundingDecimalConversion());
    writer =
        new GenericDatumWriter<>(schema, this) {
          @Override
          protected void write(Schema s, Object datum, Encoder out) throws IOException {
            // JWT claims arrive as Vert.x JSON containers
            var value = datum instanceof JsonArray a ? a.getList() : datum instanceof JsonObject o ? o.getMap() : datum;
            super.write(s, value, out);
          }

          @Override
          protected void writeString(Object datum, Encoder out) throws IOException {
            out.writeString(datum.toString()); // e.g. the UUID of a computed column
          }
        };
    reader =
        new GenericDatumReader<>(schema, schema, this) {
          @Override
          protected Class<?> findStringClass(Schema s) {
            return String.class;
          }
        };
  }

  /** Reads with the writer schema from the registry, so Avro resolves it against the reader schema. */
  Map<?, ?> decode(byte[] data, int offset, Schema writerSchema, Schema readerSchema) throws IOException {
    var r = new GenericDatumReader<Object>(writerSchema, readerSchema, this) {
      @Override protected Class<?> findStringClass(Schema s) { return String.class; } };
    return (Map<?, ?>) r.read(null, DecoderFactory.get().binaryDecoder(data, offset, data.length - offset, null));
  }

  byte[] encode(Map<?, ?> value) throws IOException {
    var out = new ByteArrayOutputStream();
    var encoder = EncoderFactory.get().directBinaryEncoder(out, null);
    writer.write(value, encoder);
    encoder.flush();
    return out.toByteArray();
  }

  Map<?, ?> decode(byte[] data) throws IOException {
    return (Map<?, ?>) reader.read(null, DecoderFactory.get().binaryDecoder(data, null));
  }

  @Override
  public Object newRecord(Object old, Schema schema) {
    return new LinkedHashMap<String, Object>();
  }

  @Override
  @SuppressWarnings("unchecked")
  public void setField(Object record, String name, int position, Object value) {
    ((Map<String, Object>) record).put(name, value);
  }

  @Override
  public Object getField(Object record, String name, int position) {
    return ((Map<?, ?>) record).get(name);
  }

  /** The default GenericData.Array compares its elements as Avro records, which the Maps are not. */
  @Override
  public Object newArray(Object old, int size, Schema schema) {
    return new ArrayList<>(size);
  }

  /** Flink only derives unions of null and one other type. */
  @Override
  public int resolveUnion(Schema union, Object datum) {
    var nullIndex = union.getIndexNamed("null");
    return datum == null ? nullIndex : 1 - nullIndex;
  }

  /** Picks the conversion by logical type alone, since values arrive in several Java types. */
  @Override
  @SuppressWarnings({"unchecked", "rawtypes"})
  public Conversion getConversionByClass(Class datumClass, LogicalType logicalType) {
    return getConversionFor(logicalType);
  }

  private abstract static class ObjectConversion extends Conversion<Object> {
    private final String logicalTypeName;

    ObjectConversion(String logicalTypeName) {
      this.logicalTypeName = logicalTypeName;
    }

    @Override public Class<Object> getConvertedType() { return Object.class; }
    @Override public String getLogicalTypeName() { return logicalTypeName; }
  }

  private static final class DateConversion extends ObjectConversion {
    DateConversion() { super("date"); }
    @Override public Integer toInt(Object v, Schema s, LogicalType t) { return Math.toIntExact(((LocalDate) v).toEpochDay()); }
    @Override public Object fromInt(Integer v, Schema s, LogicalType t) { return LocalDate.ofEpochDay(v); }
  }

  private static final class TimeConversion extends ObjectConversion {
    TimeConversion() { super("time-millis"); }
    @Override public Integer toInt(Object v, Schema s, LogicalType t) { return (int) (((LocalTime) v).toNanoOfDay() / 1_000_000); }
    @Override public Object fromInt(Integer v, Schema s, LogicalType t) { return LocalTime.ofNanoOfDay(v * 1_000_000L); }
  }

  private static final class TimestampConversion extends ObjectConversion {
    TimestampConversion(String name) { super(name); }
    @Override public Long toLong(Object v, Schema s, LogicalType t) { return ((OffsetDateTime) v).toInstant().toEpochMilli(); }
    @Override public Object fromLong(Long v, Schema s, LogicalType t) { return Instant.ofEpochMilli(v).atOffset(ZoneOffset.UTC); }
  }

  private static final class RoundingDecimalConversion extends ObjectConversion {
    RoundingDecimalConversion() { super("decimal"); }
    @Override public ByteBuffer toBytes(Object v, Schema s, LogicalType t) {
      var scale = ((LogicalTypes.Decimal) t).getScale();
      return DECIMAL.toBytes(new BigDecimal(v.toString()).setScale(scale, RoundingMode.HALF_UP), s, t); // checks precision
    }
    @Override public Object fromBytes(ByteBuffer v, Schema s, LogicalType t) { return DECIMAL.fromBytes(v, s, t); }
  }
}
