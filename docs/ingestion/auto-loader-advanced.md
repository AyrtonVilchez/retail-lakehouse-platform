# Advanced Auto Loader Ingestion

## Overview

This implementation demonstrates incremental ingestion of multiple CSV files
using Databricks Auto Loader.

The exercise covers:

- Multi-file ingestion.
- Incremental batch processing.
- Duplicate detection and deduplication.
- Bronze and Silver layer separation.
- Ingestion monitoring.

## Source Structure

Files are organized into three independent batches:

- batch_1: 100 records
- batch_2: 100 records
- batch_3: 100 records

Total records ingested: 300.

## Auto Loader Configuration

Each batch uses its own:

- Source directory.
- Schema location.
- Checkpoint location.

All batches write into the same Bronze table:

`retail.bronze.sales_advanced`

The ingestion uses `availableNow=True` to process available files
and stop automatically after completing the batch.

## Deduplication

Bronze preserves all ingested records, including duplicates.

Silver applies deduplication using `transaction_id`:

`retail.silver.sales_advanced_deduplicated`

| Layer | Total records | Unique transactions |
|---|---:|---:|
| Bronze | 300 | 285 |
| Silver | 285 | 285 |

The 15 duplicate records are preserved in Bronze and removed from Silver.

**Note:** `transaction_id` is a valid deduplication key for this exercise's
generated dataset, where each record represents one transaction.
For real retail line-item data, a transaction can contain multiple products.
A line-level identifier or composite key would therefore be required.

## Monitoring

Delta Lake history was used to inspect streaming ingestion operations.

| Batch | Output rows | Output bytes | Added files |
|---|---:|---:|---:|
| 1 | 100 | 6,946 | 1 |
| 2 | 100 | 6,939 | 1 |
| 3 | 100 | 6,883 | 1 |
| **Total** | **300** | **20,768** | **3** |

Three streaming updates were registered in the Delta table history.

## Key Learnings

- Process multiple file arrivals incrementally.
- Use separate checkpoints for independent ingestion streams.
- Preserve raw records in Bronze.
- Apply deduplication in Silver.
- Monitor ingestion through Delta Lake history.