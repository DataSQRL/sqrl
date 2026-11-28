import java.time.*; import java.util.*; import java.util.concurrent.*; import io.vertx.core.json.*;
import org.apache.flink.formats.avro.*; import org.apache.flink.formats.avro.AvroFormatOptions.AvroEncoding; import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.table.data.*; import org.apache.flink.table.types.DataType; import org.apache.flink.table.types.logical.RowType; import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import static org.apache.flink.table.api.DataTypes.*;
public class T {
  static int ok, bad; static void check(String l, boolean c) { System.out.println((c ? "PASS " : "FAIL ") + l); if (c) ok++; else bad++; }
  static AvroRowDataSerializationSchema ser(RowType t) throws Exception { var s = new AvroRowDataSerializationSchema(t, AvroEncoding.BINARY, false); s.open(null); return s; }
  static AvroRowDataDeserializationSchema de(RowType t) throws Exception { var s = new AvroRowDataDeserializationSchema(t, InternalTypeInfo.of(t), AvroEncoding.BINARY, false); s.open(null); return s; }
  static AvroMapCodec codec(RowType t) { return new AvroMapCodec(AvroSchemaConverter.convertToSchema(t, false).toString()); }
  static RowType rt(DataType d) { return (RowType) d.getLogicalType(); }
  public static void main(String[] a) throws Exception {
    var t = rt(ROW(FIELD("id", STRING().notNull()), FIELD("cust", BIGINT().notNull()), FIELD("small", SMALLINT()), FIELD("f", FLOAT()), FIELD("d", DOUBLE()), FIELD("b", BOOLEAN()), FIELD("amount", DECIMAL(10,2).notNull()), FIELD("note", STRING()), FIELD("day", DATE()), FIELD("tm", TIME(3)), FIELD("ts3", TIMESTAMP_LTZ(3).notNull()), FIELD("lts3", TIMESTAMP(3)), FIELD("tags", ARRAY(STRING())), FIELD("m", MAP(STRING(), INT())), FIELD("nested", ROW(FIELD("x", INT().notNull()), FIELD("at", DATE()))), FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull()), FIELD("qty", INT().notNull())).notNull()))).notNull());
    var now = OffsetDateTime.parse("2026-11-28T10:15:30.123+02:00"); var v = new LinkedHashMap<String,Object>(); var id = UUID.randomUUID();
    v.put("id", id); v.put("cust", 7L); v.put("small", 3); v.put("f", 1.5d); v.put("d", 2.5d); v.put("b", true); v.put("amount", 12.345d); v.put("day", LocalDate.of(2026,11,28)); v.put("tm", LocalTime.of(1,2,3,4_000_000)); v.put("ts3", now); v.put("lts3", now);
    v.put("tags", new JsonArray().add("a").addNull()); v.put("m", new JsonObject().put("k", 1)); v.put("nested", Map.of("x", 1, "at", LocalDate.of(2026,1,2))); v.put("items", List.of(Map.of("sku","s","qty",2)));
    var c = codec(t); var bytes = c.encode(v); var row = de(t).deserialize(bytes); var back = ser(t).serialize(row);
    check("Flink re-encodes the server's bytes identically", Arrays.equals(bytes, back));
    check("Flink reads timestamp", row.getTimestamp(10, 3).toInstant().equals(now.toInstant()));
    check("Flink reads decimal rounded HALF_UP", row.getDecimal(6, 10, 2).toString().equals("12.35"));
    var m = c.decode(back); System.out.println(m);
    check("server reads id as String", id.toString().equals(m.get("id"))); check("server reads OffsetDateTime", now.toInstant().equals(((OffsetDateTime) m.get("ts3")).toInstant()));
    check("server reads omitted nullable as null", m.containsKey("note") && m.get("note") == null); check("nested record is a Map", m.get("nested") instanceof Map); check("array of records holds Maps", ((List<?>) m.get("items")).get(0) instanceof Map);
    var dt = rt(ROW(FIELD("t", DECIMAL(4,2).notNull())).notNull());
    try { codec(dt).encode(Map.of("t", 12345.67)); check("decimal overflow rejected", false); } catch (Exception e) { check("decimal overflow rejected: " + e.getMessage(), true); }
    var nn = rt(ROW(FIELD("k", STRING().notNull()), FIELD("n", BIGINT())).notNull()); var nul = rt(ROW(FIELD("k", STRING()), FIELD("n", BIGINT())).notNull());
    var fb = ser(nn).serialize(GenericRowData.of(StringData.fromString("eu"), 5L));
    check("PK col: resolved NOT NULL schema decodes", "eu".equals(codec(nn).decode(fb).get("k")));
    try { System.out.println("  nullable-PK schema gives " + codec(nul).decode(fb)); check("PK col: nullable schema (pre-resolution type) must not decode", false); } catch (Exception e) { check("PK col: nullable schema (pre-resolution type) fails: " + e, true); }
    var pool = Executors.newFixedThreadPool(8); var fs = new ArrayList<Future<Boolean>>();
    for (int i = 0; i < 20000; i++) fs.add(pool.submit(() -> Arrays.equals(c.encode(v), bytes) && c.decode(bytes).equals(m))); boolean all = true; for (var f : fs) all &= f.get(); pool.shutdown(); check("20k concurrent encode/decode on one codec", all);
    System.out.println(ok + " passed, " + bad + " failed");
  }
}
