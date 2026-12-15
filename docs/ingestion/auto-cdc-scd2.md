# Customer CDC with AUTO CDC — SCD Type 2

## 1. Overview

This implementation introduces Slowly Changing Dimension Type 2 (SCD Type 2) using Databricks Lakeflow AUTO CDC.

Unlike SCD Type 1, which overwrites previous values, SCD Type 2 preserves historical versions of customer records, allowing the reconstruction of customer states at different points in time.

## 2. Architecture

```text
Bronze CDC Events
       |
       v
Lakeflow AUTO CDC
   (SCD Type 2)
       |
       v
Silver Customers SCD2
```

**Source:** `retail.bronze.customers_cdc_events`

**Target:** `retail.silver.customers_scd2`

**Pipeline:** `retail-customers-auto-cdc-scd2`

## 3. Configuration

The pipeline uses the following configuration:

- Product edition: Advanced
- Compute: Serverless
- Pipeline mode: Triggered
- Catalog: `retail`
- Target schema: `silver`
- Primary key: `customer_id`
- Sequence column: `sequence_num`
- Delete condition: `operation = 'DELETE'`
- SCD type: 2

The implementation uses `dp.create_auto_cdc_flow()` with `stored_as_scd_type=2`.

## 4. Historical Tracking

AUTO CDC manages two system columns:

- `__START_AT`: beginning of a record version's validity.
- `__END_AT`: end of a record version's validity. A NULL value identifies the current version.

Customer changes generate new historical versions rather than overwriting previous records.

## 5. Validation Results

Six CDC events were processed successfully.

| Customer | Versions | Active | Historical |
|---|---:|---:|---:|
| CUST001 | 2 | 1 | 1 |
| CUST002 | 1 | 0 | 1 |
| CUST003 | 2 | 1 | 1 |
| **Total** | **5** | **2** | **3** |

### 5.1 Customer History

- CUST001: REGULAR → VIP.
- CUST002: PREMIUM → DELETE.
- CUST003: REGULAR → PREMIUM.

### 5.2 SCD1 vs. SCD2 Consistency

The current records in SCD2 were compared with the SCD1 table.

Result: 2 of 2 active customers matched successfully.

### 5.3 Historical Reconstruction

The state of the customer dimension at sequence 3 was reconstructed successfully:

- CUST001: VIP.
- CUST002: PREMIUM.
- CUST003: Not yet created.

## 6. Key Learnings

- Implemented historical change tracking with Lakeflow AUTO CDC.
- Preserved previous customer versions.
- Managed record validity using `__START_AT` and `__END_AT`.
- Processed INSERT, UPDATE, and DELETE operations.
- Reconstructed historical customer states.
- Validated consistency between SCD Type 1 and SCD Type 2.

## 7. Conclusion

The SCD Type 2 implementation successfully extends the Retail Lakehouse Platform with historical tracking capabilities, preserving customer changes while maintaining a reliable current state.