import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*; import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.datatype.jsr310.JavaTimeModule; import com.github.luben.zstd.Zstd;
import java.io.ByteArrayOutputStream; import java.math.BigDecimal; import java.time.*; import java.util.*; import java.util.function.*;
import org.apache.flink.formats.avro.*; import org.apache.flink.formats.avro.AvroFormatOptions.AvroEncoding; import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.formats.common.TimestampFormat; import org.apache.flink.formats.json.*; import org.apache.flink.table.data.*; import org.apache.flink.table.runtime.typeutils.InternalTypeInfo; import org.apache.flink.table.types.logical.RowType;
import static org.apache.flink.table.api.DataTypes.*;
public class B {
  static final int N = 20_000; static final Random R = new Random(42);
  interface Enc { byte[] apply(int i) throws Exception; } interface Dec { Object apply(byte[] b) throws Exception; }
  static double time(int rounds, IntConsumerEx body) throws Exception { double best = Double.MAX_VALUE; for (int r = 0; r < rounds; r++) { long t = System.nanoTime(); for (int i = 0; i < N; i++) body.accept(i); double ns = (System.nanoTime() - t) / (double) N; if (r >= 2) best = Math.min(best, ns); } return best; }
  interface IntConsumerEx { void accept(int i) throws Exception; }
  static Object sink;
  static void run(String shape, String side, String fmt, int header, Enc enc, Dec dec) throws Exception {
    var bytes = new byte[N][]; long raw = 0; for (int i = 0; i < N; i++) { bytes[i] = enc.apply(i); raw += bytes[i].length + header; }
    long z1 = 0, z10 = 0, z100 = 0, z1000 = 0; for (int batch : new int[]{1, 10, 100, 1000}) { long total = 0; for (int s = 0; s < N; s += batch) { var o = new ByteArrayOutputStream(); for (int i = s; i < Math.min(N, s + batch); i++) { o.write(new byte[header]); o.write(bytes[i]); } total += Zstd.compress(o.toByteArray(), 3).length; } if (batch == 1) z1 = total; else if (batch == 10) z10 = total; else if (batch == 100) z100 = total; else z1000 = total; }
    double e = time(8, i -> sink = enc.apply(i)); double d = time(8, i -> sink = dec.apply(bytes[i]));
    System.out.printf("%-7s %-7s %-16s %6.1f %7.1f %7.1f %7.1f %7.1f %7.0f %7.0f%n", shape, side, fmt, raw / (double) N, z1 / (double) N, z10 / (double) N, z100 / (double) N, z1000 / (double) N, e, d);
  }
  public static void main(String[] a) throws Exception {
    var orders = (RowType) ROW(FIELD("order_id", STRING().notNull()), FIELD("customer_id", BIGINT().notNull()), FIELD("channel", STRING().notNull()), FIELD("region", STRING()), FIELD("amount", DECIMAL(10,2).notNull()),
      FIELD("placed_at", TIMESTAMP_LTZ(3).notNull()), FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull()), FIELD("qty", INT().notNull())).notNull()).notNull()), FIELD("note", STRING())).notNull().getLogicalType();
    var sensor = (RowType) ROW(FIELD("sensor_id", INT().notNull()), FIELD("temperature", DOUBLE().notNull()), FIELD("humidity", DOUBLE()), FIELD("reading_time", TIMESTAMP_LTZ(3).notNull())).notNull().getLogicalType();
    var base = Instant.parse("2026-11-28T10:00:00Z"); String[] channels = {"web", "app", "store"}; String[] regions = {"eu-west", "us-east", "apac", null};
    var om = new ArrayList<Map<String,Object>>(); var sm = new ArrayList<Map<String,Object>>();
    for (int i = 0; i < N; i++) { var m = new LinkedHashMap<String,Object>(); m.put("order_id", UUID.randomUUID().toString()); m.put("customer_id", 100_000L + R.nextInt(50_000)); m.put("channel", channels[R.nextInt(3)]); m.put("region", regions[R.nextInt(4)]);
      m.put("amount", new BigDecimal(R.nextInt(100_000)).movePointLeft(2)); m.put("placed_at", base.plusMillis(i * 37L + R.nextInt(30)).atOffset(ZoneOffset.UTC)); var items = new ArrayList<Map<String,Object>>(); for (int k = 0, n = 1 + R.nextInt(4); k < n; k++) items.add(Map.of("sku", "SKU-" + (10000 + R.nextInt(2000)), "qty", 1 + R.nextInt(5)));
      m.put("items", items); m.put("note", R.nextInt(10) == 0 ? "please ring the bell twice" : null); om.add(m);
      var s = new LinkedHashMap<String,Object>(); s.put("sensor_id", R.nextInt(500)); s.put("temperature", 15 + R.nextGaussian() * 5); s.put("humidity", R.nextInt(5) == 0 ? null : 40 + R.nextGaussian() * 10); s.put("reading_time", base.plusMillis(i * 100L).atOffset(ZoneOffset.UTC)); sm.add(s); }
    var json = new ObjectMapper().registerModule(new JavaTimeModule()).disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    System.out.printf("%-7s %-7s %-16s %6s %7s %7s %7s %7s %7s %7s%n", "record", "side", "format", "bytes", "zstd/1", "zstd/10", "zst/100", "zstd/1k", "enc ns", "dec ns");
    for (var shape : List.of("orders", "sensor")) { var type = shape.equals("orders") ? orders : sensor; var maps = shape.equals("orders") ? om : sm;
      var rows = maps.stream().map(m -> MapRowAdapter.toRow(m, type)).toList();
      // Flink side: RowData <-> bytes with each format's runtime classes
      var js = new JsonRowDataSerializationSchema(type, TimestampFormat.ISO_8601, JsonFormatOptions.MapNullKeyMode.FAIL, "null", false, false); js.open(null);
      var jd = new JsonRowDataDeserializationSchema(type, InternalTypeInfo.of(type), false, false, TimestampFormat.ISO_8601); jd.open(null);
      run(shape, "flink", "json", 0, i -> js.serialize(rows.get(i)), jd::deserialize);
      var as = new AvroRowDataSerializationSchema(type, AvroEncoding.BINARY, false); as.open(null); var ad = new AvroRowDataDeserializationSchema(type, InternalTypeInfo.of(type), AvroEncoding.BINARY, false); ad.open(null);
      run(shape, "flink", "avro", 5, i -> as.serialize(rows.get(i)), ad::deserialize);
      var ps = new ProtoSchema(type, Map.of()); var pc = new ProtoRowCodec(type, ProtoSchema.parse(ps.serialized()));
      run(shape, "flink", "protobuf dynamic", 0, i -> pc.encode(rows.get(i)), pc::decode);
      var dc = new ProtoDirectCodec(type, ProtoSchema.parse(ps.serialized()));
      for (int i = 0; i < N; i++) if (!Arrays.equals(dc.encode(rows.get(i)), pc.encode(rows.get(i))) || !MapRowAdapter.toMap(dc.decode(pc.encode(rows.get(i))), type).equals(MapRowAdapter.toMap(rows.get(i), type))) throw new IllegalStateException("direct codec differs at " + i + ": " + MapRowAdapter.toMap(dc.decode(pc.encode(rows.get(i))), type) + " vs " + MapRowAdapter.toMap(rows.get(i), type));
      run(shape, "flink", "protobuf direct", 0, i -> dc.encode(rows.get(i)), dc::decode);
      // server side: Map <-> bytes
      run(shape, "server", "json", 0, i -> json.writeValueAsBytes(maps.get(i)), b -> json.readValue(b, Map.class));
      var ac = new AvroMapCodec(AvroSchemaConverter.convertToSchema(type, false).toString());
      run(shape, "server", "avro", 5, i -> ac.encode(maps.get(i)), ac::decode);
      run(shape, "server", "protobuf direct", 0, i -> dc.encode(MapRowAdapter.toRow(maps.get(i), type)), b -> MapRowAdapter.toMap(dc.decode(b), type));
    }

  }
  static byte[] js(RowType t, Map<String,Object> m) throws Exception { var s = new JsonRowDataSerializationSchema(t, TimestampFormat.ISO_8601, JsonFormatOptions.MapNullKeyMode.FAIL, "null", false, false); s.open(null); return s.serialize(MapRowAdapter.toRow(m, t)); }
}
