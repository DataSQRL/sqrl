# All Rows as of the Event Time

Use this guide when one event needs **many rows** of another table as they were at the event time. Examples are an order that needs every discount rule, or a payment that needs every active fraud rule, where the table stores each rule as its own row.

When the event needs only one row for a key, use a temporal join. This is also the case for a CEL policy that the event selects by key, see [cel](../functions/cel.md).

## Why a temporal join is not enough

A temporal join (`FOR SYSTEM_TIME AS OF`) gives each event **at most one row for each key**. Its condition must have an equality on every column of the primary key. A condition such as `ON o.amount >= r.min_amount` fails to compile:

```text
Currently the join key in Temporal Table Join can not be empty.
```

A regular join on all rows compiles, but it gives the **current** rows. When a rule changes later, the results of old events change too, and the join keeps every event in its state.

## Choose the pattern

| The event needs, as of its time | Use |
|---|---|
| One row for a key that the event has | A temporal join, see [Stream Enrichment](stream-enrichment.md) |
| A fixed number of rows, where each row gives the next key, such as a manager chain of 3 levels | One temporal join for each level |
| All rows of a small table, or all rows for one key of the event | Bundle, temporal join, unbundle (below) |
| All rows of a large table | A different data model. Ask the user. |

## Bundle, temporal join, unbundle

A temporal join returns one row, so put all the rows into one row:

1. **Bundle:** after each change, collect the latest version of every row into one JSON object.
2. **Temporal join:** each event reads the bundle that was valid at its time.
3. **Unbundle:** turn the bundle back into one typed row for each entry, in SQL.
4. **Apply the rule** in SQL.

Example: discount rules change during the day. Each order gets the highest discount of all rules that are valid at `order_time` and whose `min_amount` the order reaches.

```sql
CREATE TABLE DiscountRule (
  rule_id STRING NOT NULL,
  min_amount DECIMAL(10, 2) NOT NULL,
  pct INT NOT NULL,
  active BOOLEAN NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR updated_at AS updated_at - INTERVAL '0.001' SECOND
);

CREATE TABLE Orders (
  order_id STRING NOT NULL,
  amount DECIMAL(10, 2) NOT NULL,
  order_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR order_time AS order_time - INTERVAL '0.001' SECOND
);

-- 1. Bundle: one JSON object with the latest version of every rule, after each change
_RuleBundleStream := SELECT
    SUBSTRING(CONCAT('all', rule_id), 1, 3) AS bundle_key,   -- always 'all'
    updated_at,
    jsonb_to_string(jsonb_object_agg(rule_id,
        JSON_OBJECT('rule_id' VALUE rule_id, 'min_amount' VALUE min_amount, 'pct' VALUE pct, 'active' VALUE active))
      OVER (PARTITION BY SUBSTRING(CONCAT('all', rule_id), 1, 3) ORDER BY updated_at
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS rules
  FROM DiscountRule;

_RuleBundle := DISTINCT _RuleBundleStream ON bundle_key ORDER BY updated_at DESC;

-- 2. Temporal join: each order reads the bundle that was valid at order_time
_OrderWithBundle := SELECT o.order_id, o.amount, o.order_time, b.rules
  FROM Orders o
  JOIN _RuleBundle FOR SYSTEM_TIME AS OF o.order_time AS b
    ON b.bundle_key = SUBSTRING(CONCAT('all', o.order_id), 1, 3);

-- 3. Unbundle: one typed row for each rule that was valid at order_time
_OrderRule := SELECT o.order_id, o.amount, o.order_time,
    JSON_VALUE(r.rule_json, '$.rule_id') AS rule_id,
    CAST(JSON_VALUE(r.rule_json, '$.min_amount') AS DECIMAL(10, 2)) AS min_amount,
    JSON_VALUE(r.rule_json, '$.pct' RETURNING INTEGER) AS pct,
    JSON_VALUE(r.rule_json, '$.active' RETURNING BOOLEAN) AS active
  FROM _OrderWithBundle o
  CROSS JOIN UNNEST(JSON_QUERY(o.rules, '$.*' RETURNING ARRAY<STRING>)) AS r(rule_json);

-- 4. Apply the rule
OrderRule := SELECT order_id, amount, order_time, rule_id, min_amount, pct
  FROM _OrderRule WHERE active AND amount >= min_amount;

OrderDiscount := SELECT order_id, MAX(pct) AS best_pct FROM OrderRule GROUP BY order_id;
```

Rule `r1` gives 5 and `r2` gives 25, both from 10:00. Rule `r3` gives 15 from 11:00. At 12:00, `r2` changes to 2:

| Order | Rules at `order_time` | `best_pct` |
|---|---|---|
| 10:30 | `r1` = 5, `r2` = 25 | 25 |
| 11:30 | `r1` = 5, `r2` = 25, `r3` = 15 | 25 |
| 12:30 | `r1` = 5, `r2` = 2, `r3` = 15 | 15 |

The first two orders keep 25 after the change at 12:00.

## Rules for each step

- **Watermark:** subtract at least 1 ms, as the example does. With `WATERMARK FOR updated_at AS updated_at`, Flink drops the second of two changes with the same timestamp as late, without an error. The bundle then misses that row.
- **Window frame:** use `RANGE`, not `ROWS`. With `RANGE`, all changes with the same timestamp get the same complete bundle.
- **Constant key:** compute the constant from a column on both sides, as `SUBSTRING(CONCAT('all', rule_id), 1, 3)` does. A literal `'all'` fails with the `join key ... can not be empty` error above.
- **Real key:** when the event needs only the rows for one of its keys, bundle by that key and leave out the constant. Use `PARTITION BY region`, `DISTINCT ... ON region` and `ON b.region = o.region`. The work then runs in parallel.
- **Removed rows:** keep an `active` or `deleted` column in the bundle, and filter on it after the unbundle. The bundle keeps the latest version of each key, so a removed row must arrive as a new version.
- **Events before the first bundle:** the `JOIN` drops them. To keep them, use `LEFT JOIN` for the temporal join and `LEFT JOIN UNNEST(...) AS r(rule_json) ON TRUE` for the unbundle. The columns of the rule are then `NULL`.
- **Types:** JSON keeps no SQL types. `JSON_VALUE ... RETURNING` gives `STRING`, `BOOLEAN`, `INTEGER` and `DOUBLE`. For `DECIMAL` and `BIGINT`, use `CAST(JSON_VALUE(...) AS ...)`.
- **Timestamps:** put a timestamp into the bundle as `CAST(effective_from AS STRING)`, and read it back with `CAST(JSON_VALUE(...) AS TIMESTAMP_LTZ(3))`. Without the first `CAST`, JSON holds the form `2026-01-01T10:00:00Z`. Flink cannot cast that form back, and the job fails with `DateTimeParseException`.
- **Business rule:** keep the unbundle and the rule in SQL. When a rule needs a UDF, give the UDF the typed columns of `_OrderRule`, not the JSON bundle.

## Limits

- **Size:** each event copies and parses the whole bundle, and a constant key uses one Flink task. Use the pattern for small reference data, such as rules, configuration or members.
- **Aggregation after the unbundle:** the unbundled rows are a `STREAM` with the event time, so later temporal joins work. A `GROUP BY` for each event, as in `OrderDiscount`, gives a `STATE` table. Do it at the end of the pipeline.
- **Versions that start in the future:** when a row has its own start time, such as `effective_from`, the latest version is not always the valid one. Aggregate by the row key and the version, for example `jsonb_object_agg(CONCAT(rule_id, ':', CAST(updated_at AS STRING)), ...)`, so that the bundle keeps every version. After the unbundle, filter on `effective_from <= order_time` and keep the latest version for each event and row key with `ROW_NUMBER()`. The result is a `STATE` table.
