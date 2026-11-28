import io.confluent.kafka.schemaregistry.avro.AvroSchema; import io.confluent.kafka.schemaregistry.client.*; import java.nio.ByteBuffer; import java.util.Map;
import org.apache.kafka.common.errors.SerializationException; import org.apache.kafka.common.serialization.Serializer;
public class AvroSerializer implements Serializer<Map> {
  private SchemaRegistryClient registry; private String subject, schema; private AvroMapCodec codec; private volatile Integer id;
  @Override public void configure(Map<String, ?> c, boolean isKey) { var p = isKey ? "key." : "value."; schema = (String) c.get(p + "avro.schema"); subject = (String) c.get(p + "avro.subject");
    codec = new AvroMapCodec(schema); registry = new CachedSchemaRegistryClient((String) c.get("schema.registry.url"), 1000, c); }
  @Override public byte[] serialize(String topic, Map data) { if (data == null) return null; try { if (id == null) id = registry.register(subject, new AvroSchema(schema));
      var body = codec.encode(data); return ByteBuffer.allocate(5 + body.length).put((byte) 0).putInt(id).put(body).array(); } catch (Exception e) { throw new SerializationException("Failed to write Avro record for subject " + subject, e); } }
}
