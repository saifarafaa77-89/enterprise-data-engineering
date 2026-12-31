# Local execution evidence

These files were produced by executing the project on December 30, 2026, using local PySpark 4.0.1 with Python 3.12.16 and Java 21.

- run_metrics.json: pipeline metrics after successful Parquet writes.
- verification.json: independent CSV-oracle verification of the persisted tables plus SQL query result row counts.
- 01–04 CSV files: full SQL query outputs, not manually constructed samples.

All quality gates and independent integration checks passed on the 100,000-row seeded dataset. The SQL ranking query uses a global window over only 500 product aggregates; Spark warned that the window uses a single partition. For very large ranks consider a distributed top-N strategy. No Fabric runtime or GitHub Actions execution is represented here.
