-- =====================================================
-- RETAIL LAKEHOUSE PLATFORM
-- Historical Data Ingestion
-- Technology: Databricks COPY INTO
-- Target: Unity Catalog - Bronze Layer
-- =====================================================


COPY INTO retail.bronze.customers
FROM '/Volumes/retail/bronze/raw/Customers.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true',
    'dateFormat' = 'yyyy-MM-dd',
    'timestampFormat' = 'yyyy-MM-dd HH:mm:ss'
)
COPY_OPTIONS (
    'mergeSchema' = 'false'
);

COPY INTO retail.bronze.products
FROM (
    SELECT
    product_id,
    sku,
    product_name,
    category,
    subcategory,
    brand,
    CAST(unit_cost AS DECIMAL(12,2)) AS unit_cost,
    CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
    supplier,
    is_active,
    CAST(created_at AS TIMESTAMP) AS created_at,
    updated_at
    FROM '/Volumes/retail/bronze/raw/Products.csv'
)
FILEFORMAT = CSV
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true',
    'dateFormat' = 'yyyy-MM-dd',
    'timestampFormat' = 'yyyy-MM-dd HH:mm:ss'
)
COPY_OPTIONS (
    'mergeSchema' = 'false'
);


COPY INTO retail.bronze.stores 
FROM (
    SELECT
        store_id, 
        store_name, 
        store_type, 
        city, 
        state, 
        country, 
        CAST(postal_code AS STRING) AS postal_code, 
        opening_date, 
        CAST(square_meters AS DECIMAL(10,2)) AS square_meters, 
        manager_name, 
        is_active
    FROM '/Volumes/retail/bronze/raw/Stores.csv'
)
FILEFORMAT = CSV
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true',
    'dateFormat' = 'yyyy-MM-dd',
    'timestampFormat' = 'yyyy-MM-dd HH:mm:ss'
)
COPY_OPTIONS (
    'mergeSchema' = 'false'
);

COPY INTO retail.bronze.historical_sales
FROM (
    SELECT
        transaction_id, 
        transaction_date,
        CAST(transaction_time AS STRING) AS transaction_time,
        customer_id, 
        product_id, 
        store_id, 
        quantity,
        CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
        CAST(discount_percent AS DECIMAL(5,2)) AS discount_percent,
        CAST(discount_amount AS DECIMAL(12,2)) AS discount_amount,
        CAST(total_amount AS DECIMAL(14,2)) AS total_amount,
        payment_method,
        sales_channel,
        transaction_status,
        currency
    FROM '/Volumes/retail/bronze/raw/Historical_Sales.csv'
)
FILEFORMAT = CSV
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true',
    'dateFormat' = 'yyyy-MM-dd',
    'timestampFormat' = 'yyyy-MM-dd HH:mm:ss'
)
COPY_OPTIONS(
    'mergeSchema' = 'false'
);

