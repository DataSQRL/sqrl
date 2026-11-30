import java.math.BigDecimal; import java.time.*; import java.util.*;
import org.apache.flink.table.data.*; import org.apache.flink.table.types.DataType; import org.apache.flink.table.types.logical.RowType;
import static org.apache.flink.table.api.DataTypes.*;
public class P {
  static int ok, bad; static void check(String l, boolean c) { System.out.println((c ? "PASS " : "FAIL ") + l); if (c) ok++; else bad++; }
  static RowType rt(DataType d) { return (RowType) d.getLogicalType(); }
  static Object attempt(java.util.concurrent.Callable<Object> c) { try { return c.call(); } catch (Throwable e) { return "ERROR " + e.getClass().getSimpleName() + ": " + e.getMessage(); } }
  public static void main(String[] a) throws Exception {
    var all = rt(ROW(FIELD("id", STRING().notNull()), FIELD("cust", BIGINT().notNull()), FIELD("small", SMALLINT()), FIELD("tiny", TINYINT()), FIELD("f", FLOAT()), FIELD("d", DOUBLE()), FIELD("b", BOOLEAN()),
      FIELD("amount", DECIMAL(10,2).notNull()), FIELD("note", STRING()), FIELD("day", DATE()), FIELD("tm", TIME(3)), FIELD("ts3", TIMESTAMP_LTZ(3).notNull()), FIELD("ts6", TIMESTAMP_LTZ(6)), FIELD("ts9", TIMESTAMP_LTZ(9)), FIELD("lts", TIMESTAMP(6)),
      FIELD("bin", BYTES()), FIELD("tags", ARRAY(STRING())), FIELD("nums", ARRAY(INT().notNull())), FIELD("m", MAP(STRING(), INT())), FIELD("mi", MAP(INT().notNull(), STRING())), FIELD("ms", MULTISET(INT().notNull())),
      FIELD("nested", ROW(FIELD("x", INT().notNull()), FIELD("at", TIMESTAMP_LTZ(3)), FIELD("arr", ARRAY(TIMESTAMP_LTZ(6))))), FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull()), FIELD("qty", INT().notNull())).notNull())),
      FIELD("matrix", ARRAY(ARRAY(INT()))), FIELD("EXPR$0", INT()), FIELD("my-col", INT()), FIELD("nullList", ARRAY(STRING())), FIELD("emptyList", ARRAY(STRING())), FIELD("nullMap", MAP(STRING(), INT())), FIELD("mapNull", MAP(STRING(), ROW(FIELD("z", INT()))))).notNull());
    var schema = new ProtoSchema(all, Map.of()); var desc = ProtoSchema.parse(schema.serialized());
    System.out.println("descriptor bytes in the plan: " + schema.serialized().length + " (" + Base64.getEncoder().encodeToString(schema.serialized()).length() + " as base64)");
    var codec = new ProtoRowCodec(all, desc);
    var now = OffsetDateTime.parse("2026-11-28T10:15:30.123456789+02:00"); var v = new LinkedHashMap<String,Object>();
    v.put("id", UUID.randomUUID()); v.put("cust", 7L); v.put("small", 3); v.put("tiny", 1); v.put("f", 1.5d); v.put("d", 2.5d); v.put("b", false); v.put("amount", 12.345d); v.put("day", LocalDate.of(2026,11,28)); v.put("tm", LocalTime.of(1,2,3,4_000_000));
    v.put("ts3", now.withNano(123_000_000)); v.put("ts6", now.withNano(123_456_000)); v.put("ts9", now); v.put("lts", now.withNano(123_456_000)); v.put("bin", new byte[]{1,2}); v.put("tags", Arrays.asList("a", null, "c")); v.put("nums", List.of(1,2,3));
    v.put("m", new LinkedHashMap<>(Map.of("k", 1))); v.put("mi", Map.of(1, "one")); v.put("ms", Map.of(3, 2)); v.put("nested", Map.of("x", 0, "at", now, "arr", Arrays.asList(now, null))); v.put("items", List.of(Map.of("sku","s","qty",2)));
    v.put("matrix", Arrays.asList(Arrays.asList(1, null), null, List.of())); v.put("nullList", null); v.put("emptyList", List.of()); v.put("nullMap", null); v.put("mapNull", new HashMap<>(Collections.singletonMap("k", null))); v.put("EXPR$0", 5); v.put("my-col", 6);
    var bytes = codec.encode(MapRowAdapter.toRow(v, all)); var back = MapRowAdapter.toMap(codec.decode(bytes), all); System.out.println(back);
    check("round trip keeps the false boolean and 0 inside the nested row", Boolean.FALSE.equals(back.get("b")) && Integer.valueOf(0).equals(((Map) back.get("nested")).get("x")));
    check("TIMESTAMP_LTZ(9) keeps nanoseconds", ((OffsetDateTime) back.get("ts9")).toInstant().equals(now.toInstant()));
    check("TIMESTAMP_LTZ(6) and TIMESTAMP(6) keep microseconds", ((OffsetDateTime) back.get("ts6")).getNano() == 123_456_000 && ((OffsetDateTime) back.get("lts")).getNano() == 123_456_000);
    check("nested TIMESTAMP_LTZ, also in an array with a null element", ((List) ((Map) back.get("nested")).get("arr")).get(1) == null && ((List) ((Map) back.get("nested")).get("arr")).size() == 2);
    check("null array element, multiset, nested arrays with nulls", ((List) back.get("tags")).get(1) == null && Integer.valueOf(2).equals(((Map) back.get("ms")).get(3)) && ((List) back.get("matrix")).get(1) == null && ((List)((List) back.get("matrix")).get(0)).get(1) == null);
    check("null array stays null, empty array stays empty, null map, map with a null value", back.get("nullList") == null && ((List) back.get("emptyList")).isEmpty() && back.get("nullMap") == null && ((Map) back.get("mapNull")).containsKey("k") && ((Map) back.get("mapNull")).get("k") == null);
    check("non-string map keys", "one".equals(((Map) back.get("mi")).get(1)));
    check("decimal rounded HALF_UP to its scale", new BigDecimal("12.35").equals(back.get("amount")));
    check("column names that Avro rejects (EXPR$0, my-col)", Integer.valueOf(5).equals(back.get("EXPR$0")) && Integer.valueOf(6).equals(back.get("my-col")));
    check("absent nullable column reads as null", back.get("note") == null && back.containsKey("note"));
    var bytes2 = new ProtoRowCodec(all, ProtoSchema.parse(new ProtoSchema(all, schema.numbers).serialized())).encode(MapRowAdapter.toRow(v, all));
    check("regenerating the schema from the field numbers gives the same bytes", Arrays.equals(bytes, bytes2));
    try { new ProtoSchema(rt(ROW(FIELD("i", INTERVAL(DAY(), SECOND(3))))), Map.of()); check("INTERVAL", false); } catch (Exception e) { System.out.println("INFO INTERVAL: " + e.getMessage()); }

    System.out.println("--- evolution, with the field numbers of the previous version (the mutation database)");
    var v1 = rt(ROW(FIELD("order_id", STRING().notNull()), FIELD("customer_id", INT().notNull()), FIELD("region", STRING()), FIELD("amount", DECIMAL(10,2).notNull()), FIELD("placed_at", TIMESTAMP_LTZ(3).notNull()),
      FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull()), FIELD("qty", INT().notNull())).notNull())), FIELD("legacy", STRING())).notNull());
    var v2 = rt(ROW(FIELD("order_id", STRING().notNull()), FIELD("customer_id", BIGINT().notNull()), FIELD("channel", STRING()), FIELD("region", STRING().notNull()), FIELD("amount", DECIMAL(12,4).notNull()), FIELD("placed_at", TIMESTAMP_LTZ(6).notNull()),
      FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull()), FIELD("gift", BOOLEAN()), FIELD("qty", INT().notNull())).notNull())), FIELD("note", STRING())).notNull());
    var s1 = new ProtoSchema(v1, Map.of()); var s2 = new ProtoSchema(v2, s1.numbers);
    System.out.println("v1 numbers " + s1.numbers); System.out.println("v2 numbers " + s2.numbers);
    var c1 = new ProtoRowCodec(v1, ProtoSchema.parse(s1.serialized())); var c2 = new ProtoRowCodec(v2, ProtoSchema.parse(s2.serialized()));
    var at = OffsetDateTime.parse("2026-11-28T10:15:30.123Z"); var r1 = new LinkedHashMap<String,Object>(); r1.put("order_id","a"); r1.put("customer_id", 5); r1.put("region","eu"); r1.put("amount", 12.34); r1.put("placed_at", at); r1.put("items", List.of(Map.of("sku","x","qty",2))); r1.put("legacy","old");
    var r2 = new LinkedHashMap<String,Object>(); r2.put("order_id","b"); r2.put("customer_id", 5_000_000_000L); r2.put("channel","web"); r2.put("region","us"); r2.put("amount", 1.2345); r2.put("placed_at", at.withNano(123_456_000)); r2.put("items", List.of(Map.of("sku","y","qty",3,"gift",true))); r2.put("note","hi");
    var b1 = c1.encode(MapRowAdapter.toRow(r1, v1)); var b2 = c2.encode(MapRowAdapter.toRow(r2, v2));
    var n = MapRowAdapter.toMap(c2.decode(b1), v2); System.out.println("v2 reads v1: " + n);
    check("new reader, old record: inserted/appended columns null, INT read as BIGINT, decimal rescaled to 12.3400", n.get("channel") == null && n.get("note") == null && Long.valueOf(5).equals(n.get("customer_id")) && new BigDecimal("12.3400").equals(n.get("amount")) && "x".equals(((Map)((List) n.get("items")).get(0)).get("sku")));
    var o = MapRowAdapter.toMap(c1.decode(b2), v1); System.out.println("v1 reads v2: " + o);
    check("old reader, new record: unknown fields skipped, dropped column null", o.get("legacy") == null && "us".equals(o.get("region")) && "y".equals(((Map)((List) o.get("items")).get(0)).get("sku")));
    System.out.println("  old reader sees customer_id " + o.get("customer_id") + " for 5000000000 (BIGINT narrowed to INT), amount " + o.get("amount") + " for 1.2345 in DECIMAL(10,2)");

    System.out.println("--- dangers: what a compile-time check has to catch, since no registry checks anything");
    var p1 = rt(ROW(FIELD("a", INT().notNull()), FIELD("s", STRING())).notNull()); var p2 = rt(ROW(FIELD("a", INT().notNull()), FIELD("n", STRING()), FIELD("s", STRING())).notNull());
    var old = new ProtoRowCodec(p1, ProtoSchema.parse(new ProtoSchema(p1, Map.of()).serialized())).encode(GenericRowData.of(1, StringData.fromString("value of s")));
    System.out.println("  inserted column, numbers by position (no history):   " + new ProtoRowCodec(p2, ProtoSchema.parse(new ProtoSchema(p2, Map.of()).serialized())).decode(old) + "   <- s's value read as n, silently");
    var f1 = rt(ROW(FIELD("x", FLOAT().notNull()), FIELD("y", INT())).notNull()); var f2 = rt(ROW(FIELD("x", DOUBLE().notNull()), FIELD("y", INT())).notNull()); var sf = new ProtoSchema(f1, Map.of());
    var fb = new ProtoRowCodec(f1, ProtoSchema.parse(sf.serialized())).encode(GenericRowData.of(1.5f, 7));
    System.out.println("  FLOAT -> DOUBLE: " + attempt(() -> new ProtoRowCodec(f2, ProtoSchema.parse(new ProtoSchema(f2, sf.numbers).serialized())).decode(fb)) + "   <- wire types differ, the value is dropped as an unknown field");
    var t1 = rt(ROW(FIELD("x", INT()), FIELD("y", INT())).notNull()); var t2 = rt(ROW(FIELD("x", STRING()), FIELD("y", INT())).notNull()); var st = new ProtoSchema(t1, Map.of());
    var tb = new ProtoRowCodec(t1, ProtoSchema.parse(st.serialized())).encode(GenericRowData.of(42, 7));
    System.out.println("  INT -> STRING:   " + attempt(() -> new ProtoRowCodec(t2, ProtoSchema.parse(new ProtoSchema(t2, st.numbers).serialized())).decode(tb)));
    var z1 = rt(ROW(FIELD("x", INT().notNull())).notNull()); var z2 = rt(ROW(FIELD("x", INT().notNull()), FIELD("y", BIGINT().notNull()), FIELD("t", TIMESTAMP_LTZ(3).notNull())).notNull()); var sz = new ProtoSchema(z1, Map.of());
    var zb = new ProtoRowCodec(z1, ProtoSchema.parse(sz.serialized())).encode(GenericRowData.of(1));
    System.out.println("  added NOT NULL columns: " + attempt(() -> new ProtoRowCodec(z2, ProtoSchema.parse(new ProtoSchema(z2, sz.numbers).serialized())).decode(zb)));
    var e1 = rt(ROW(FIELD("x", TIMESTAMP_LTZ(3).notNull())).notNull()); var e2 = rt(ROW(FIELD("x", TIMESTAMP(3).notNull())).notNull()); var se = new ProtoSchema(e1, Map.of());
    var eb = new ProtoRowCodec(e1, ProtoSchema.parse(se.serialized())).encode(GenericRowData.of(TimestampData.fromInstant(at.toInstant())));
    System.out.println("  TIMESTAMP_LTZ -> TIMESTAMP: " + attempt(() -> new ProtoRowCodec(e2, ProtoSchema.parse(new ProtoSchema(e2, se.numbers).serialized())).decode(eb)) + "   <- same wire type, meaning changes (UTC wall clock)");
    var d1 = rt(ROW(FIELD("x", DECIMAL(10,4).notNull())).notNull()); var d2 = rt(ROW(FIELD("x", DECIMAL(10,2).notNull())).notNull()); var sd = new ProtoSchema(d1, Map.of());
    var db = new ProtoRowCodec(d1, ProtoSchema.parse(sd.serialized())).encode(GenericRowData.of(DecimalData.fromBigDecimal(new BigDecimal("1.2345"), 10, 4)));
    System.out.println("  DECIMAL scale 4 -> 2: " + attempt(() -> new ProtoRowCodec(d2, ProtoSchema.parse(new ProtoSchema(d2, sd.numbers).serialized())).decode(db)) + "   <- rounded, lossy");
    System.out.println(ok + " passed, " + bad + " failed");
  }}
