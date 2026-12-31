# Resume-ready project entry

**Enterprise E-commerce Data Engineering Pipeline** | PySpark, Python, Spark SQL, Parquet, Microsoft Fabric (deployment template)

- Developed a reproducible Bronze–Silver–Gold data pipeline processing 100,000 synthetic e-commerce records with PySpark and Spark SQL.
- Implemented schema validation, deterministic deduplication, and a quarantine layer, producing 98,000 clean records while isolating 2,000 invalid or duplicate rows.
- Built daily sales and product-level Gold aggregates with automated row-count and revenue reconciliation; independently verified the persisted outputs and SQL analytics queries.
- Designed a Microsoft Fabric deployment template for OneLake-managed Delta tables and documented SQL analytics endpoint and Data Factory integration steps.

For a shorter resume, use the first three bullets. Add a link to your published GitHub repository after reviewing and running the project yourself. The fourth bullet describes a design/template, not a live deployment. Do not list this as professional work experience or claim realized financial impact.

## Interview talking points

- Why keep Bronze raw? It supports auditability and replay.
- Why use a quarantine layer? Rejected rows can be inspected without polluting analytical tables.
- Why integer cents? It provides reproducible currency rounding and avoids float drift.
- How did you validate results? Row counts, unique keys, monetary reconciliation, and an independent Python oracle comparing complete Gold aggregates.
- How would this scale? Incremental ingestion and Delta MERGE, partitioning based on workload, staged publication, monitoring, and automated data quality SLAs.
- What did you personally learn? Run the project, explain each transformation, inspect the outputs, and be prepared to demonstrate a change (e.g., a new quality rule). Present only work and understanding you can substantiate.
