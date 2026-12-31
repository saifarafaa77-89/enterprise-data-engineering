# Deploy to Microsoft Fabric (not executed in this project)

Prerequisite: Fabric-enabled workspace and capacity, ability to create a Lakehouse and run Spark notebooks. Use a **new dedicated Lakehouse** because this pipeline replaces five named tables on each run.

1. Create a Lakehouse and attach it as the notebook's default Lakehouse. Use the default schema (dbo for schema-enabled Lakehouses).
2. On your computer run `python -m src.generate` from the repository root. Upload `data/raw/orders.csv` into the Lakehouse Files area as `Files/raw/orders.csv`.
3. Upload `src/pipeline.py` to `Files/code/pipeline.py`. Import the included `fabric/run_fabric.ipynb` into the workspace as a notebook, then attach the Lakehouse. Alternatively copy the notebook's code cells into a new PySpark notebook.
4. Run the notebook. It uses the already-created Fabric Spark session and switches the writer from Parquet paths to managed Delta tables. Inspect the output metrics and compare with `evidence/run_metrics.json`. If your runtime does not support TRY_CAST, use a compatible Fabric runtime; do not silently coerce malformed values.
5. Confirm the five tables appear in Lakehouse Tables. Open its SQL analytics endpoint after metadata sync; run the queries in `sql/`. Prefix names with `dbo.` if required. SQL endpoint is read-only for the data; Spark performs all writes.
6. Optional: add a Data Factory pipeline, insert a Notebook activity targeting this notebook, configure its connection, run manually, then schedule only after verification. Optional: build a Power BI semantic model using Gold tables and create monthly/region/product visuals.

Do not claim Fabric deployment, Delta persistence, pipeline scheduling, Power BI publishing, endpoint validation, or cloud performance unless you actually execute and verify those steps. CI is supplied as a workflow definition, not a completed GitHub-hosted run.

Official documentation:
- https://learn.microsoft.com/fabric/data-engineering/lakehouse-notebook-load-data
- https://learn.microsoft.com/fabric/data-engineering/lakehouse-overview
- https://learn.microsoft.com/en-us/fabric/data-warehouse/get-started-lakehouse-sql-analytics-endpoint
