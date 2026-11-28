import java.util.*; import org.apache.avro.*; import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter; import org.apache.flink.table.types.DataType; import static org.apache.flink.table.api.DataTypes.*;
public class M {
  static boolean canRead(Schema reader, Schema writer) { return SchemaCompatibility.checkReaderWriterCompatibility(reader, writer).getType() == SchemaCompatibilityType.COMPATIBLE; }
  static Schema nonNull(Schema s) { return s.isUnion() ? s.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).findFirst().orElse(s) : s; }
  /** Avro resolves the physical type only, so a changed scale or time unit would silently change the value. */
  static boolean sameLogicalTypes(Schema a, Schema b) { a = nonNull(a); b = nonNull(b); if (!Objects.equals(a.getLogicalType(), b.getLogicalType())) return false; if (a.getType() != b.getType()) return true;
    final Schema other = b; return switch (a.getType()) { case RECORD -> a.getFields().stream().allMatch(f -> other.getField(f.name()) == null || sameLogicalTypes(f.schema(), other.getField(f.name()).schema()));
      case ARRAY -> sameLogicalTypes(a.getElementType(), b.getElementType()); case MAP -> sameLogicalTypes(a.getValueType(), b.getValueType()); default -> true; }; }
  static Schema s(Object... kv) { var f = new ArrayList<Field>(); for (int i = 0; i < kv.length; i += 2) f.add(FIELD((String) kv[i], (DataType) kv[i + 1])); return AvroSchemaConverter.convertToSchema(ROW(f).notNull().getLogicalType(), false); }
  public static void main(String[] x) { var I = INT().notNull(); Object[][] c = {
    {"Append a nullable column", s("a", I), s("a", I, "n", STRING())}, {"Insert a nullable column", s("a", I, "b", I), s("a", I, "n", STRING(), "b", I)}, {"Reorder columns", s("a", I, "b", STRING()), s("b", STRING(), "a", I)},
    {"Drop a nullable column", s("a", I, "n", STRING()), s("a", I)}, {"Add a nullable nested field", s("r", ROW(FIELD("x", I))), s("r", ROW(FIELD("x", I), FIELD("y", STRING())))},
    {"VARCHAR(10) to VARCHAR(20)", s("a", VARCHAR(10)), s("a", VARCHAR(20))}, {"SMALLINT to INT", s("a", SMALLINT().notNull()), s("a", I)},
    {"Add a NOT NULL column", s("a", I), s("a", I, "n", STRING().notNull())}, {"Drop a NOT NULL column", s("a", I, "b", I), s("a", I)}, {"NOT NULL to nullable", s("a", I), s("a", INT())}, {"Nullable to NOT NULL", s("a", INT()), s("a", I)},
    {"INT to BIGINT", s("a", I), s("a", BIGINT().notNull())}, {"FLOAT to DOUBLE", s("a", FLOAT().notNull()), s("a", DOUBLE().notNull())}, {"Rename a nullable column", s("a", I, "n", STRING()), s("a", I, "m", STRING())},
    {"DECIMAL(10,2) to DECIMAL(12,4)", s("a", DECIMAL(10,2)), s("a", DECIMAL(12,4))}, {"DECIMAL(10,2) to DECIMAL(12,2)", s("a", DECIMAL(10,2)), s("a", DECIMAL(12,2))}, {"TIMESTAMP_LTZ(3) to TIMESTAMP(3)", s("a", TIMESTAMP_LTZ(3)), s("a", TIMESTAMP(3))},
    {"BIGINT to TIMESTAMP_LTZ(3)", s("a", BIGINT()), s("a", TIMESTAMP_LTZ(3))}, {"Nested DECIMAL scale change", s("r", ARRAY(ROW(FIELD("d", DECIMAL(10,2))))), s("r", ARRAY(ROW(FIELD("d", DECIMAL(10,3)))))}};
    System.out.printf("%-34s %-14s %-14s %-12s %s%n", "change", "new reads old", "old reads new", "same logical", "=> verdict");
    for (var r : c) { var o = (Schema) r[1]; var n = (Schema) r[2]; boolean b = canRead(n, o), f = canRead(o, n), l = sameLogicalTypes(n, o); System.out.printf("%-34s %-14s %-14s %-12s %s%n", r[0], b, f, l, b && f && l ? "allowed" : "REJECTED"); } }}
