import java.time.*; import java.util.*; import java.util.concurrent.*; import java.util.concurrent.atomic.*;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter; import static org.apache.flink.table.api.DataTypes.*;
public class C { public static void main(String[] a) throws Exception {
  var t = T.rt(ROW(FIELD("id", STRING().notNull()), FIELD("amount", DECIMAL(10,2).notNull()), FIELD("ts3", TIMESTAMP_LTZ(3).notNull()), FIELD("tags", ARRAY(STRING())), FIELD("items", ARRAY(ROW(FIELD("sku", STRING().notNull())).notNull()))).notNull());
  var v = new LinkedHashMap<String,Object>(); v.put("id","x"); v.put("amount",1.25d); v.put("ts3", OffsetDateTime.parse("2026-11-28T10:15:30.123Z")); v.put("tags", Arrays.asList("a", null)); v.put("items", List.of(Map.of("sku","s")));
  var c = T.codec(t); var bytes = c.encode(v); var m = c.decode(bytes);
  System.out.println("single-thread encode stable: " + Arrays.equals(c.encode(v), bytes));
  System.out.println("single-thread decode equals: " + c.decode(bytes).equals(m));
  for (var k : m.keySet()) { try { System.out.println("  " + k + " " + m.get(k).getClass().getName() + " eq=" + m.get(k).equals(c.decode(bytes).get(k))); } catch (Throwable e) { System.out.println("  " + k + " equals threw " + e); } }
  for (boolean shared : new boolean[]{true, false}) { var pool = Executors.newFixedThreadPool(8); var enc = new AtomicInteger(); var dec = new AtomicInteger(); var ex = new ConcurrentHashMap<String,Integer>(); var tl = ThreadLocal.withInitial(() -> T.codec(t)); var s = m.toString(); var fs = new ArrayList<Future<?>>();
    for (int i = 0; i < 50000; i++) fs.add(pool.submit(() -> { try { var x = shared ? c : tl.get(); if (!Arrays.equals(x.encode(v), bytes)) enc.incrementAndGet(); if (!x.decode(bytes).toString().equals(s)) dec.incrementAndGet(); } catch (Throwable e) { ex.merge(e.toString(), 1, Integer::sum); } }));
    for (var f : fs) f.get(); pool.shutdown(); System.out.println((shared ? "shared" : "per-thread") + " codec, 50k x 8 threads: encode mismatches=" + enc + " decode mismatches=" + dec + " exceptions=" + ex); }
}}
