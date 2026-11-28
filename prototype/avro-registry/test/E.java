import java.util.*; import java.io.*; import org.apache.avro.*; import org.apache.avro.generic.*; import org.apache.avro.io.*; import org.apache.avro.message.*; import org.apache.avro.file.*;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter; import org.apache.flink.table.data.*; import org.apache.flink.table.types.logical.RowType;
import static org.apache.flink.table.api.DataTypes.*;
public class E {
  static void attempt(String l, java.util.concurrent.Callable<Object> c) { try { System.out.println(l + " => OK   " + c.call()); } catch (Throwable e) { Throwable r = e; while (r.getCause() != null) r = r.getCause(); System.out.println(l + " => FAIL " + r); } }
  public static void main(String[] a) throws Exception {
    RowType v1 = T.rt(ROW(FIELD("a", INT().notNull()), FIELD("s", STRING())).notNull());
    RowType v2 = T.rt(ROW(FIELD("a", INT().notNull()), FIELD("s", STRING()), FIELD("n", STRING())).notNull());
    Schema s1 = AvroSchemaConverter.convertToSchema(v1, false), s2 = AvroSchemaConverter.convertToSchema(v2, false);
    byte[] old = T.ser(v1).serialize(GenericRowData.of(5, StringData.fromString("hi")));
    byte[] neu = T.ser(v2).serialize(GenericRowData.of(6, StringData.fromString("yo"), StringData.fromString("new")));
    System.out.println("Avro's own verdict, can v2 read v1: " + SchemaCompatibility.checkReaderWriterCompatibility(s2, s1).getType() + ", can v1 read v2: " + SchemaCompatibility.checkReaderWriterCompatibility(s1, s2).getType());
    System.out.println("--- Flink 'avro' format on Kafka (table schema only)");
    attempt("v1 table reads v1 record", () -> T.de(v1).deserialize(old));
    attempt("v2 table reads v2 record", () -> T.de(v2).deserialize(neu));
    attempt("v1 table (old deployment) reads v2 record", () -> T.de(v1).deserialize(neu));
    attempt("v2 table (new deployment) reads v1 record", () -> T.de(v2).deserialize(old));
    System.out.println("--- same bytes, reader is told the writer schema");
    attempt("v2 reads v1 record", () -> new GenericDatumReader<GenericRecord>(s1, s2).read(null, DecoderFactory.get().binaryDecoder(old, null)));
    attempt("v1 reads v2 record", () -> new GenericDatumReader<GenericRecord>(s2, s1).read(null, DecoderFactory.get().binaryDecoder(neu, null)));
    System.out.println("--- Avro single-object encoding (10 byte header with schema fingerprint)");
    var r = new GenericData.Record(s1); r.put("a", 5); r.put("s", "hi"); var enc = new BinaryMessageEncoder<GenericRecord>(GenericData.get(), s1).encode(r);
    byte[] so = new byte[enc.remaining()]; enc.get(so); System.out.println("raw=" + old.length + "B single-object=" + so.length + "B");
    var dec = new BinaryMessageDecoder<GenericRecord>(GenericData.get(), s2); dec.addSchema(s1);
    attempt("v2 reads v1 record", () -> dec.decode(so));
    System.out.println("--- Avro file (schema in the file header)");
    var bo = new ByteArrayOutputStream(); try (var w = new DataFileWriter<GenericRecord>(new GenericDatumWriter<>(s1)).create(s1, bo)) { w.append(r); }
    attempt("v2 reads v1 file", () -> new DataFileReader<GenericRecord>(new SeekableByteArrayInput(bo.toByteArray()), new GenericDatumReader<>(null, s2)).next());
  }}
