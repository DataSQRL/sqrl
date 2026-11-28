import io.confluent.kafka.schemaregistry.avro.AvroSchema; import io.confluent.kafka.schemaregistry.client.*; import java.nio.ByteBuffer; import java.util.Map; import org.apache.avro.Schema;
import org.apache.kafka.common.errors.SerializationException; import org.apache.kafka.common.serialization.Deserializer;
public class AvroDeserializer implements Deserializer<Map> {
  private SchemaRegistryClient registry; private Schema reader; private AvroMapCodec codec;
  @Override public void configure(Map<String, ?> c, boolean isKey) { var s = (String) c.get((isKey ? "key." : "value.") + "avro.schema"); reader = new Schema.Parser().parse(s); codec = new AvroMapCodec(s); registry = new CachedSchemaRegistryClient((String) c.get("schema.registry.url"), 1000, c); }
  @Override public Map deserialize(String topic, byte[] d) { if (d == null) return null; try { var b = ByteBuffer.wrap(d); if (b.get() != 0) throw new SerializationException("Unknown magic byte");
      var writer = ((AvroSchema) registry.getSchemaById(b.getInt())).rawSchema(); return codec.decode(d, 5, writer, reader); } catch (SerializationException e) { throw e; } catch (Exception e) { throw new SerializationException("Failed to read Avro record from " + topic, e); } }
}
