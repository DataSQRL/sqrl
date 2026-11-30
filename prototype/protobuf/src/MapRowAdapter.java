import java.math.*;
import java.time.*;
import java.util.*;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

/**
 * The server side: converts the Maps of GraphQL to Flink rows and back, so that the server
 * encodes with the same codec as Flink. The row type comes with the plan.
 */
public final class MapRowAdapter {
  static RowData toRow(Map<?, ?> map, RowType type) {
    var row = new GenericRowData(type.getFieldCount());
    for (int i = 0; i < type.getFieldCount(); i++) {
      row.setField(i, toInternal(map.get(type.getFieldNames().get(i)), type.getTypeAt(i)));
    }
    return row;
  }

  static Map<String, Object> toMap(RowData row, RowType type) {
    var map = new LinkedHashMap<String, Object>();
    for (int i = 0; i < type.getFieldCount(); i++) {
      map.put(type.getFieldNames().get(i), toExternal(RowData.createFieldGetter(type.getTypeAt(i), i).getFieldOrNull(row), type.getTypeAt(i)));
    }
    return map;
  }

  private static Object toInternal(Object v, LogicalType t) {
    if (v == null) {
      return null;
    }
    return switch (t.getTypeRoot()) {
      case BOOLEAN -> v;
      case TINYINT -> ((Number) v).byteValue();
      case SMALLINT -> ((Number) v).shortValue();
      case INTEGER -> ((Number) v).intValue();
      case BIGINT -> ((Number) v).longValue();
      case FLOAT -> ((Number) v).floatValue();
      case DOUBLE -> ((Number) v).doubleValue();
      case CHAR, VARCHAR -> StringData.fromString(v.toString());
      case BINARY, VARBINARY -> v;
      case DECIMAL -> {
        var dt = (DecimalType) t;
        var d = DecimalData.fromBigDecimal(new BigDecimal(v.toString()).setScale(dt.getScale(), RoundingMode.HALF_UP), dt.getPrecision(), dt.getScale());
        if (d == null) {
          throw new IllegalArgumentException(v + " does not fit " + t);
        }
        yield d;
      }
      case DATE -> (int) ((LocalDate) v).toEpochDay();
      case TIME_WITHOUT_TIME_ZONE -> (int) (((LocalTime) v).toNanoOfDay() / 1_000_000);
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> TimestampData.fromInstant(((OffsetDateTime) v).toInstant());
      case TIMESTAMP_WITHOUT_TIME_ZONE -> TimestampData.fromLocalDateTime(((OffsetDateTime) v).withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime());
      case ROW -> toRow((Map<?, ?>) v, (RowType) t);
      case ARRAY -> new GenericArrayData(((List<?>) v).stream().map(e -> toInternal(e, ((ArrayType) t).getElementType())).toArray());
      case MAP -> {
        var m = new LinkedHashMap<Object, Object>();
        ((Map<?, ?>) v).forEach((k, x) -> m.put(toInternal(k, ((MapType) t).getKeyType()), toInternal(x, ((MapType) t).getValueType())));
        yield new GenericMapData(m);
      }
      case MULTISET -> {
        var m = new LinkedHashMap<Object, Object>();
        ((Map<?, ?>) v).forEach((k, x) -> m.put(toInternal(k, ((MultisetType) t).getElementType()), ((Number) x).intValue()));
        yield new GenericMapData(m);
      }
      default -> throw new IllegalArgumentException("Unsupported type: " + t);
    };
  }

  private static Object toExternal(Object v, LogicalType t) {
    if (v == null) {
      return null;
    }
    return switch (t.getTypeRoot()) {
      case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, BINARY, VARBINARY -> v;
      case CHAR, VARCHAR -> v.toString();
      case DECIMAL -> ((DecimalData) v).toBigDecimal();
      case DATE -> LocalDate.ofEpochDay((Integer) v);
      case TIME_WITHOUT_TIME_ZONE -> LocalTime.ofNanoOfDay((Integer) v * 1_000_000L);
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> ((TimestampData) v).toInstant().atOffset(ZoneOffset.UTC);
      case TIMESTAMP_WITHOUT_TIME_ZONE -> ((TimestampData) v).toLocalDateTime().atOffset(ZoneOffset.UTC);
      case ROW -> toMap((RowData) v, (RowType) t);
      case ARRAY -> {
        var a = (ArrayData) v;
        var et = ((ArrayType) t).getElementType();
        var g = ArrayData.createElementGetter(et);
        var list = new ArrayList<Object>(a.size());
        for (int j = 0; j < a.size(); j++) {
          list.add(toExternal(g.getElementOrNull(a, j), et));
        }
        yield list;
      }
      case MAP, MULTISET -> {
        var m = (MapData) v;
        var mt = t instanceof MapType x ? x : new MapType(((MultisetType) t).getElementType(), new IntType(false));
        var kg = ArrayData.createElementGetter(mt.getKeyType());
        var vg = ArrayData.createElementGetter(mt.getValueType());
        var out = new LinkedHashMap<Object, Object>();
        for (int j = 0; j < m.size(); j++) {
          out.put(toExternal(kg.getElementOrNull(m.keyArray(), j), mt.getKeyType()), toExternal(vg.getElementOrNull(m.valueArray(), j), mt.getValueType()));
        }
        yield out;
      }
      default -> throw new IllegalArgumentException("Unsupported type: " + t);
    };
  }
}
