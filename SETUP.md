# Setup and reproduction

Use a Databricks workspace with Spark, Delta Lake, requests, and write access to `workspace.default`. Adapt the fully qualified table names consistently if your catalog differs.

1. Import and run `notebooks/01_historical_ingestion.py` once in an empty target schema. It initializes 2025 Bronze and refuses to overwrite an existing table.
2. Import and run `notebooks/02_daily_pipeline.py`. It loads subsequent days through yesterday and rebuilds Silver and Gold. It overwrites Silver and Gold, not Bronze.
3. Run the SQL validation and metadata scripts after the tables exist. The dashboard SQL contains selected queries, not a complete dashboard export.
4. Configure a daily notebook Job at 10:00 and a separate dashboard refresh at 10:30 Berlin local time. These schedules are independent, not a dependency chain.

The daily notebook is the original tested export. The initialization notebook is a publication adaptation of the historical extraction, with explicit schema, HTTP checks, record-count checks and a non-overwrite guard. It has been syntax-checked but not executed in Databricks. SQL formatting preserves the supplied calculations; the duplicate-group query also exposes the key fields. Screenshots are cropped/redacted snapshots, not a live dashboard.
