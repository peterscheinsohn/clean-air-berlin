# Clean Air Berlin | End-to-End Air Quality Analytics

An automated data engineering and analytics project built on Databricks to monitor nitrogen dioxide (NO₂) concentrations across five air quality monitoring stations in Berlin.

The project covers the complete data lifecycle, from API ingestion and data transformation to data quality validation, governance, orchestration and interactive BI dashboards. See [SETUP.md](SETUP.md) for reproduction steps and publication notes.

## 1. Project Objectives

- Build an automated and reproducible data pipeline.
- Monitor temporal and spatial differences in NO₂ concentrations across Berlin.
- Implement incremental data ingestion and duplicate prevention.
- Ensure data quality and traceability throughout the pipeline.
- Deliver analytical insights through interactive dashboards.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Data platform | Databricks Free Edition |
| Data processing | Python, PySpark |
| Analytical queries | SQL |
| Data ingestion | REST API, JSON |
| Storage | Delta Lake |
| Architecture | Bronze, Silver, Gold |
| Orchestration | Databricks Jobs |
| Data governance | Unity Catalog |
| Visualization | Databricks AI/BI Dashboards |

## 3. Data Source

The project uses publicly available hourly NO₂ measurements provided by the German Environment Agency (Umweltbundesamt).

- Source: https://luftdaten.umweltbundesamt.de/
- Measurement unit: µg/m³
- Granularity: hourly
- Historical coverage: from January 2025
- Monitoring stations: DEBE010, DEBE056, DEBE065, DEBE068 and DEBE069

As of December 23, 2026, the pipeline contains 86,520 hourly records covering the period through December 22, 2026.

## 4. Data Architecture

```mermaid
flowchart TD
    A[Umweltbundesamt REST API] --> B[Bronze: Raw Hourly Records]
    B --> C[Silver: Validated Hourly Records]
    C --> D[Gold: Daily Aggregations]
    C --> E[Gold: Monthly Aggregations]
    D --> F[AI/BI Dashboard]
    E --> F
    C --> F
```

### Bronze Layer

- Extracts hourly measurements from the REST API.
- Preserves original measurement values.
- Implements station-specific watermark-based incremental loading.
- Prevents duplicate ingestion using a composite key and a left anti join.

### Silver Layer

- Converts source timestamps into structured timestamp values.
- Validates critical fields and composite-key uniqueness.
- Checks expected hourly record counts and station coverage.
- Identifies missing NO₂ values and simultaneous measurement gaps across stations.
- Preserves missing measurement values for transparent quality monitoring.

### Gold Layer

- Generates daily and monthly station-level aggregations.
- Calculates average, minimum and maximum NO₂ concentrations.
- Tracks total records, non-null measurements and missing values.
- Reconciles aggregated measurement counts against the Silver layer.

## 5. Data Quality

The pipeline implements the following data quality controls:

- Duplicate detection using station code and measurement timestamp.
- Missing or invalid critical field detection.
- Expected hourly record count validation.
- Monitoring station coverage validation.
- Missing NO₂ measurement monitoring.
- Cross-layer reconciliation diagnostics.

### Data Quality Snapshot

December 23, 2026:

| Metric | Value |
|---|---:|
| Total hourly records | 86,520 |
| Non-null NO₂ measurements | 85,857 |
| Missing NO₂ values | 663 |
| Measurement value completeness | 99.23% |
| Duplicate rate | 0% |
| Daily Gold records | 3,605 |
| Monthly Gold records | 120 |

Missing measurement values are distinguished from entirely absent hourly records.

## 6. Automation and Incremental Loading

The pipeline is configured to run daily using Databricks Jobs.

| Process | Scheduled time |
|---|---|
| ELT pipeline | 10:00 |
| Dashboard refresh | 10:30 |

Times are based on Berlin local time.

### Pipeline Orchestration

![Databricks daily pipeline orchestration](screenshots/06_pipeline_orchestration.png)

### Dashboard Refresh

![Dashboard refresh schedule](screenshots/07_dashboard_refresh.png)

The incremental loading process identifies the latest available measurement for each station and retrieves new records through the previous day.

Bronze is updated incrementally, while Silver and Gold are rebuilt from the accumulated data.

Repeated manual execution confirmed row-count idempotency: rerunning the pipeline without new source data did not increase table row counts.

The scheduled processes have been configured. Their first unattended execution remains to be verified.

## 7. Data Governance

Unity Catalog provides centralized metadata management and data traceability.

The project includes:

- Managed Delta tables.
- Table descriptions and column-level documentation.
- Automatically captured table-level lineage.
- Column-level lineage for NO₂ measurements and derived analytical metrics.
- Table ownership and permission management capabilities.
- Delta table version history.

Metadata retention was verified for the Silver table following a pipeline rerun.

### Table Lineage

![Table-level lineage from Bronze through Silver to Gold tables](screenshots/04_table_lineage.png)

### Column Lineage

![Column-level lineage for NO₂ measurements and derived metrics](screenshots/05_column_lineage.png)

## 8. Interactive Dashboard

The dashboard consists of three analytical pages. The repository includes selected dashboard SQL queries, not a complete dashboard export.

### Air Quality Monitoring

![Air quality monitoring dashboard](screenshots/01_air_quality_monitoring.png)

- Overall weighted average NO₂ concentration by monitoring station.
- Monthly NO₂ concentration trends.
- Interactive station and monthly period filters.

### Air Quality Heterogeneity

![Air quality heterogeneity dashboard](screenshots/02_air_quality_heterogeneity.png)

- Highest and lowest monthly average concentrations.
- Monthly maximum-to-minimum concentration ratios across stations.
- Temporal variation in spatial differences.

### Data Quality Monitoring

![Data quality monitoring dashboard](screenshots/03_data_quality_monitoring.png)

- Measurement value completeness.
- Missing measurements.
- Duplicate rate.
- Missing measurements by monitoring station.

## 9. Selected Analytical Findings

Based on the available measurement period:

- Overall average NO₂ concentrations range from approximately 7.43 to 24.71 µg/m³ across the five stations.
- The highest observed station-level monthly average is 37.23 µg/m³.
- The lowest observed station-level monthly average is 4.15 µg/m³.
- The peak monthly maximum-to-minimum ratio is 5.59.
- Missing measurement values are unevenly distributed across monitoring stations.

These findings describe observed concentration patterns and do not establish causal relationships.

## 10. Current Limitations and Future Improvements

- The watermark-based ingestion strategy does not automatically capture all historical source corrections or late-arriving records.
- Silver and Gold currently use full rebuilds rather than incremental transformations.
- Idempotency testing currently focuses on row counts rather than full content equality.
- The current month's aggregation represents a partial month until the month is complete.
- Public access to the interactive dashboard is restricted by Databricks sharing capabilities.

Potential improvements include historical backfill strategies, automated reconciliation assertions, incremental Silver and Gold processing, and enhanced pipeline monitoring.

## Author

Peter Scheinsohn

Data Analytics | Business Intelligence | Data Engineering

Berlin, Germany
