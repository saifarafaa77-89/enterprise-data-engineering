# Architecture and operational choices

```mermaid
flowchart LR
  A[Seeded CSV generator] --> B[Bronze: raw strings]
  B --> C[PySpark validation + deduplication]
  C --> D[Silver: typed orders]
  C --> Q[Quarantine: raw row + reason]
  D --> G[Quality gates + Spark SQL]
  G --> H[Gold: daily sales]
  G --> I[Gold: product sales]
  H --> J[SQL analytics / optional Power BI]
  I --> J
  Q --> K[Quality report]
```

| Concern | Local implementation | Microsoft Fabric target |
|---|---|---|
| Storage | Parquet directories | Managed Delta tables in OneLake |
| Compute | Local PySpark | Fabric Spark notebook |
| Orchestration | CLI, GitHub Actions definition | Data Factory notebook activity (manual setup) |
| Consumption | Spark SQL | SQL analytics endpoint, optional Power BI |
| Observability | JSON metrics, independent verification | Notebook output; persist metrics / monitor runs |

**Design tradeoffs:** Full refresh is simple and repeatable for 100,000 rows. Each target is overwritten; publication across multiple tables is not transactional. Validation gates are executed before writes, but an interrupted write can leave partial outputs. In production use staged tables, batch IDs and an atomic publish contract; add incremental Delta MERGE, schema evolution handling, ACLs, freshness SLAs, and monitoring. None of these future enhancements are claimed as implemented.

The duplicate rule selects the smallest numeric source row ID among valid records for each order. This project treats duplicates as quarantined rows, not silent drops. Tests verify the full Gold aggregates independently with a Python oracle. No fabricated benchmarking or claims of production use.
