import io.confluent.kafka.schemaregistry.avro.AvroSchema; import io.confluent.kafka.schemaregistry.client.*; import java.util.*; import java.time.*;
import org.apache.flink.table.api.*; import org.apache.kafka.clients.admin.*;
public class D { public static void main(String[] a) throws Exception { String REG = a[1], T = "Sub" + a[0] + System.currentTimeMillis(); var c = new CachedSchemaRegistryClient(REG, 100); System.out.println("================ " + a[0]);
  try { System.out.println("global default compatibility: " + c.getCompatibility(null)); } catch (Exception e) { System.out.println("global default compatibility: error " + e.getMessage()); }
  try (var ad = Admin.create(Map.of("bootstrap.servers", "localhost:29092"))) { ad.createTopics(List.of(new NewTopic(T, 1, (short) 1), new NewTopic(T + "n", 1, (short) 1))).all().get(); }
  for (String topic : new String[]{T, T + "n"}) { boolean none = topic.endsWith("n");
    if (none) try { c.updateCompatibility(topic + "-value", "NONE"); System.out.println("set NONE on a subject that does not exist yet: OK"); } catch (Exception e) { System.out.println("set NONE on a subject that does not exist yet: " + e.getMessage()); }
    for (String[] d : new String[][]{{"a INT NOT NULL", "1"}, {"a INT NOT NULL, must STRING NOT NULL", "1, 'x'"}, {"a STRING NOT NULL", "'x'"}}) { var t = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
      t.executeSql("CREATE TABLE snk (" + d[0] + ") WITH ('connector'='kafka-safe','properties.bootstrap.servers'='localhost:29092','topic'='" + topic + "','format'='avro-registry','avro-registry.url'='" + REG + "','avro-registry.subject'='" + topic + "-value')");
      try { t.executeSql("INSERT INTO snk VALUES (" + d[1] + ")").await(); System.out.printf("  %-8s new deployment writes subscription (%s): OK%n", none ? "NONE" : "default", d[0]); } catch (Exception e) { Throwable x = e; while (x.getCause() != null) x = x.getCause(); System.out.printf("  %-8s new deployment writes subscription (%s): JOB FAILS %s%n", none ? "NONE" : "default", d[0], String.valueOf(x.getMessage()).replaceAll("\\s+", " ").substring(0, 70)); } } }
  System.exit(0); }}
