---
title: "Iceberg Engine Configuration"
description: "Configure Apache Iceberg as a table-format engine in DataSQRL pipelines, including the catalog and warehouse of the shared iceberg connector."
---

# Iceberg Engine Configuration

Apache Iceberg is an analytic database format that provides ACID transactions, schema evolution, and time travel capabilities for large analytic datasets.

## Configuration Options

Iceberg is used as a *table-format* engine and must be paired with an [Iceberg query engine](iceberg-query.md) for query access.

## Basic Configuration

Since Iceberg is not a standalone data system but a data format, the configuration for Iceberg is managed through the shared `iceberg` connector:

```json
{
  "connectors": {
    "iceberg": {
      "warehouse": "iceberg-data",      // path the Iceberg table data is written to
      "catalog-name": "default_catalog" // the name of the catalog
    }
  }
}
```

Mutation tables (`/*+engine(iceberg) */ CREATE TABLE ...`) use the separate `iceberg-mutation` connector instead, a complete template with the same defaults as `iceberg`. Configure both when you change the catalog or warehouse, see [connector templates](../configuration#connector-templates-connectors). Before DataSQRL 0.14, mutation tables used `iceberg`, so copy its catalog and warehouse settings into `iceberg-mutation` when you upgrade (see [Upgrading from 0.13](../compatibility#upgrading-from-013)).

## Usage Notes

- Iceberg serves as a storage format, not a query engine
- Must be combined with [compatible query engine(s)](iceberg-query.md)
- Optimized for large-scale analytical workloads
