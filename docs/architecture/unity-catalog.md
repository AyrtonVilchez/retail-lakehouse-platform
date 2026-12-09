# Unity Catalog Configuration

## 1. Overview

Unity Catalog is the centralized governance layer for the Retail Lakehouse Platform.

It provides a structured organization for data assets, access control, metadata management, and data governance.

## 2. Catalog Structure

The project uses the following catalog and schemas:

```text
retail
├── bronze
├── silver
└── gold
```

### Catalog: retail

Main catalog for the Retail Lakehouse Platform.

### Schema: bronze

Stores raw data ingested from source systems.

Responsibilities:
- Historical data ingestion.
- Raw data storage.
- Data traceability.
- Initial ingestion metadata.

### Schema: silver

Stores cleaned, validated, and transformed data.

Responsibilities:
- Data cleansing.
- Deduplication.
- Data quality validation.
- Standardization.
- CDC and SCD processing.

### Schema: gold

Stores business-ready analytical data.

Responsibilities:
- Business aggregations.
- Analytical datasets.
- Reporting tables.
- Materialized Views.

## 3. Medallion Architecture

| Layer | Schema | Purpose |
|---|---|---|
| Bronze | retail.bronze | Raw data |
| Silver | retail.silver | Cleaned and validated data |
| Gold | retail.gold | Business-ready data |

## 4. Environment Configuration

| Component | Configuration |
|---|---|
| Platform | Databricks |
| Governance | Unity Catalog |
| Catalog | retail |
| Authentication | OAuth |
| CLI Profile | RETAIL_DEV |

## 5. Implementation Status

- [x] Databricks CLI installed.
- [x] OAuth authentication configured.
- [x] Unity Catalog access validated.
- [x] Catalog `retail` created.
- [x] Schema `bronze` created.
- [x] Schema `silver` created.
- [x] Schema `gold` created.

## 6. Next Steps

- Generate synthetic retail datasets.
- Implement historical data ingestion.
- Build the Bronze data layer.
- Implement incremental ingestion and transformations.