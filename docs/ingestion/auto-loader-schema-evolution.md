
# Auto Loader - Schema Evolution and Rescued Data

## 1. Objective

Demonstrate how Databricks Auto Loader handles schema changes
and incompatible data during incremental ingestion.

## 2. Schema Evolution

Source files:
- Customers_Evolution_V1.csv: 14 original columns.
- Customers_Evolution_V2.csv: 15 columns, including loyalty_tier.

Configuration:

- schemaEvolutionMode: addNewColumns
- inferColumnTypes: true
- mergeSchema: true
- trigger: availableNow

Results:
- V1 ingested: 5 records.
- V2 ingested: 5 records.
- Total records: 10.
- Final table columns: 16, including _rescued_data.
- New column detected: loyalty_tier.

### Observed behavior

Auto Loader detected the new loyalty_tier column.
The first execution stopped with UnknownFieldException.
After restarting the stream with the same checkpoint,
the new records were ingested successfully.

## 3. Schema Evolution Modes

| Mode | Behavior |
|---|---|
| addNewColumns | Adds new columns and requires stream restart. |
| rescue | Keeps the original schema and rescues new fields. |
| failOnNewColumns | Fails when new columns are detected. |
| none | Does not evolve the schema. |

## 4. Rescued Data

Test file:
- Customers_Rescued.csv

Test scenario:
- Expected type: DATE
- Actual value: INVALID_DATE
- Customer ID: CUST_RESCUED_001

Configuration:
- Explicit StructType schema.
- cloudFiles.rescuedDataColumn: _rescued_data
- Independent schema location.
- Independent checkpoint location.

Results:
- Records ingested: 1.
- birth_date: NULL.
- _rescued_data: contains the original invalid value.
- _file_path: contains the source file path.

## 5. Key Learnings

- Auto Loader supports automatic schema evolution.
- addNewColumns updates the schema and stops the stream
  so it can be restarted with the updated schema.
- Rescued Data preserves incompatible values.
- Explicit schemas provide control over expected data types.
- Independent checkpoints isolate ingestion experiments.

## 6. Conclusion

Schema Evolution and Rescued Data help build resilient
incremental ingestion pipelines in Databricks.
They allow pipelines to adapt to source changes while
preserving information that cannot be parsed correctly.
