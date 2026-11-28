import java.io.*; import java.nio.ByteBuffer; import java.time.*; import java.util.*;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient; import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import org.apache.avro.*; import org.apache.avro.generic.*;
import org.apache.flink.formats.avro.*; import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter; import org.apache.flink.formats.avro.registry.confluent.ConfluentSchemaRegistryCoder;
import org.apache.flink.table.data.*; import org.apache.flink.table.types.DataType; import org.apache.flink.table.types.logical.RowType; import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import static org.apache.flink.table.api.DataTypes.*;
public class R {
  static final MockSchemaRegistryClient REG = new MockSchemaRegistryClient(); static final String SUBJ = "Orders-value"; static int ok, bad;
  static void check(String l, boolean c) { System.out.println((c ? "PASS " : "FAIL ") + l); if (c) ok++; else bad++; }
  static RowType rt(DataType d) { return (RowType) d.getLogicalType(); }
  static Schema sch(RowType t) { return AvroSchemaConverter.convertToSchema(t, false); }
  // The Flink side: stock Flink classes, wired like RegistryAvroFormatFactory but with legacy=false
  static AvroRowDataSerializationSchema ser(RowType t) throws Exception { var s = new AvroRowDataSerializationSchema(t, new RegistryAvroSerializationSchema<>(GenericRecord.class, sch(t), () -> new ConfluentSchemaRegistryCoder(SUBJ, REG)), RowDataToAvroConverters.createConverter(t, false)); s.open(null); return s; }
  static AvroRowDataDeserializationSchema de(RowType t) throws Exception { var s = new AvroRowDataDeserializationSchema(new RegistryAvroDeserializationSchema<>(GenericRecord.class, sch(t), () -> new ConfluentSchemaRegistryCoder(REG)), AvroToRowDataConverters.createRowConverter(t, false), InternalTypeInfo.of(t)); s.open(null); return s; }
  // The server side: registry client + codec + the 5 byte Confluent header
  static byte[] srvWrite(RowType t, Map<?,?> v) throws Exception { int id = REG.register(SUBJ, new AvroSchema(sch(t))); var body = new AvroMapCodec(sch(t).toString()).encode(v); return ByteBuffer.allocate(5 + body.length).put((byte) 0).putInt(id).put(body).array(); }
  static Map<?,?> srvRead(RowType t, byte[] b) throws Exception { int id = ByteBuffer.wrap(b, 1, 4).getInt(); var w = ((AvroSchema) REG.getSchemaById(id)).rawSchema(); return new AvroMapCodec(sch(t).toString()).decode(b, 5, w, sch(t)); }
  public static void main(String[] a) throws Exception {
    var v1 = rt(ROW(FIELD("id", STRING().notNull()), FIELD("at", TIMESTAMP_LTZ(3).notNull()), FIELD("amount", DECIMAL(10,2))).notNull());
    var v2 = rt(ROW(FIELD("id", STRING().notNull()), FIELD("at", TIMESTAMP_LTZ(3).notNull()), FIELD("amount", DECIMAL(10,2)), FIELD("note", STRING())).notNull());
    var v3 = rt(ROW(FIELD("id", STRING().notNull()), FIELD("note", STRING()), FIELD("at", TIMESTAMP_LTZ(3).notNull()), FIELD("amount", DECIMAL(10,2)), FIELD("addr", ROW(FIELD("city", STRING())))).notNull());
    for (var withSchema : new boolean[]{false, true}) { try { // exactly the expression in RegistryAvroFormatFactory 2.3.0
        Optional<String> schemaString = withSchema ? Optional.of(sch(v1).toString()) : Optional.empty(); schemaString.map(s -> new Schema.Parser().parse(s)).orElse(AvroSchemaConverter.convertToSchema(v1)); check("stock avro-confluent accepts LTZ, schema option=" + withSchema, true);
      } catch (Exception e) { System.out.println("INFO stock avro-confluent rejects LTZ, 'schema' option set=" + withSchema + ": " + e.getMessage()); } }
    var at = OffsetDateTime.parse("2026-11-28T10:15:30.123Z"); var m1 = new LinkedHashMap<String,Object>(); m1.put("id","a"); m1.put("at",at); m1.put("amount",1.5d); var m2 = new LinkedHashMap<>(m1); m2.put("note","hi");
    byte[] s1 = srvWrite(v1, m1), s2 = srvWrite(v2, m2);
    check("server v1 -> Flink v1", de(v1).deserialize(s1).getTimestamp(1,3).toInstant().equals(at.toInstant()));
    var r = de(v2).deserialize(s1); check("server v1 -> Flink v2 (new reader, old record): " + r, r.isNullAt(3));
    r = de(v1).deserialize(s2); check("server v2 -> Flink v1 (old reader, new record): " + r, r.getArity() == 3);
    r = de(v3).deserialize(s2); check("server v2 -> Flink v3 (column moved + nested row added): " + r, r.getString(1).toString().equals("hi") && r.isNullAt(4));
    byte[] f1 = ser(v1).serialize(GenericRowData.of(StringData.fromString("a"), TimestampData.fromInstant(at.toInstant()), DecimalData.fromBigDecimal(new java.math.BigDecimal("1.50"),10,2)));
    check("Flink v1 bytes == server v1 bytes (incl. header and schema id)", Arrays.equals(f1, s1));
    var m = srvRead(v2, f1); check("Flink v1 -> server v2: " + m, m.containsKey("note") && m.get("note") == null && m.get("at").equals(at));
    m = srvRead(v1, ser(v2).serialize(GenericRowData.of(StringData.fromString("a"), TimestampData.fromInstant(at.toInstant()), null, StringData.fromString("hi")))); check("Flink v2 -> server v1: " + m, !m.containsKey("note"));
    System.out.println("--- what Avro's SchemaCompatibility (used by the registries) says, reader <- writer");
    Object[][] cases = {{"append nullable", v2, v1}, {"drop nullable (old reads new)", v1, v2},
      {"add NOT NULL", rt(ROW(FIELD("a", INT().notNull()), FIELD("b", INT().notNull())).notNull()), rt(ROW(FIELD("a", INT().notNull())).notNull())},
      {"INT->BIGINT", rt(ROW(FIELD("a", BIGINT().notNull())).notNull()), rt(ROW(FIELD("a", INT().notNull())).notNull())}, {"BIGINT->INT", rt(ROW(FIELD("a", INT().notNull())).notNull()), rt(ROW(FIELD("a", BIGINT().notNull())).notNull())},
      {"NOT NULL->nullable", rt(ROW(FIELD("a", INT())).notNull()), rt(ROW(FIELD("a", INT().notNull())).notNull())},
      {"DECIMAL(10,2)->(12,4)", rt(ROW(FIELD("a", DECIMAL(12,4).notNull())).notNull()), rt(ROW(FIELD("a", DECIMAL(10,2).notNull())).notNull())},
      {"LTZ(3)->LTZ(6)", rt(ROW(FIELD("a", TIMESTAMP_LTZ(6).notNull())).notNull()), rt(ROW(FIELD("a", TIMESTAMP_LTZ(3).notNull())).notNull())},
      {"LTZ(3)->TIMESTAMP(3)", rt(ROW(FIELD("a", TIMESTAMP(3).notNull())).notNull()), rt(ROW(FIELD("a", TIMESTAMP_LTZ(3).notNull())).notNull())},
      {"BIGINT->LTZ(3)", rt(ROW(FIELD("a", TIMESTAMP_LTZ(3).notNull())).notNull()), rt(ROW(FIELD("a", BIGINT().notNull())).notNull())}};
    for (var c : cases) System.out.printf("  %-32s %s%n", c[0], SchemaCompatibility.checkReaderWriterCompatibility(sch((RowType) c[1]), sch((RowType) c[2])).getType());
    var dOld = rt(ROW(FIELD("a", DECIMAL(10,2).notNull())).notNull()); var dNew = rt(ROW(FIELD("a", DECIMAL(12,4).notNull())).notNull());
    System.out.println("  DECIMAL(10,2) 12.34 read as (12,4) with writer schema known: " + de(dNew).deserialize(srvWrite(dOld, Map.of("a", 12.34))));
    System.out.println(ok + " passed, " + bad + " failed");
  }}
