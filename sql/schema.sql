-- RetailStream Data Warehouse

-- Create Medallion Architecture Schemas

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE SCHEMA IF NOT EXISTS silver;

CREATE SCHEMA IF NOT EXISTS gold;


-- Bronze Layer: Raw Kafka Transactions

CREATE TABLE IF NOT EXISTS bronze.orders (

    raw_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    topic VARCHAR(255) NOT NULL,

    partition_id INT NOT NULL,

    kafka_offset BIGINT NOT NULL,

    message_key BYTEA,

    raw_payload BYTEA,

    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT unique_kafka_message
        UNIQUE (topic, partition_id, kafka_offset)

);


-- Index for ingestion-time queries

CREATE INDEX IF NOT EXISTS idx_bronze_ingested_at
ON bronze.orders(ingested_at);

-- ==========================================
-- SILVER LAYER: CLEAN RETAIL TRANSACTIONS
-- ==========================================

CREATE TABLE IF NOT EXISTS silver.orders (

    event_id UUID PRIMARY KEY,

    raw_id BIGINT UNIQUE NOT NULL
        REFERENCES bronze.orders(raw_id),

    customer_id TEXT NOT NULL,

    product_id TEXT NOT NULL,

    category TEXT NOT NULL,

    city TEXT NOT NULL,

    quantity INT NOT NULL
        CHECK (quantity > 0),

    unit_price NUMERIC(12,2) NOT NULL
        CHECK (unit_price > 0),

    revenue NUMERIC(22,2)
        GENERATED ALWAYS AS (quantity * unit_price) STORED,

    event_time TIMESTAMPTZ NOT NULL,

    processed_at TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP

);


-- ==========================================
-- DATA QUALITY AND PROCESSING AUDIT TABLE
-- ==========================================

CREATE TABLE IF NOT EXISTS bronze.processing_results (

    raw_id BIGINT PRIMARY KEY
        REFERENCES bronze.orders(raw_id),

    status VARCHAR(20) NOT NULL
        CHECK (
            status IN (
                'ACCEPTED',
                'REJECTED',
                'DUPLICATE'
            )
        ),

    reason TEXT,

    processed_at TIMESTAMPTZ
        DEFAULT CURRENT_TIMESTAMP

);


-- ==========================================
-- INDEXES
-- ==========================================

CREATE INDEX IF NOT EXISTS idx_silver_event_time
ON silver.orders(event_time);

CREATE INDEX IF NOT EXISTS idx_silver_city
ON silver.orders(city);

CREATE INDEX IF NOT EXISTS idx_silver_category
ON silver.orders(category);

CREATE INDEX IF NOT EXISTS idx_processing_status
ON bronze.processing_results(status);

-- ==========================================
-- GOLD LAYER: BUSINESS ANALYTICS
-- ==========================================


-- 1. Daily Sales Analytics

CREATE TABLE IF NOT EXISTS gold.daily_sales (

    sales_date DATE PRIMARY KEY,

    total_orders BIGINT NOT NULL,

    total_units_sold BIGINT NOT NULL,

    total_revenue NUMERIC(30,2) NOT NULL,

    average_order_value NUMERIC(30,2) NOT NULL

);


-- 2. City-wise Sales Analytics

CREATE TABLE IF NOT EXISTS gold.city_sales (

    sales_date DATE NOT NULL,

    city TEXT NOT NULL,

    total_orders BIGINT NOT NULL,

    total_units_sold BIGINT NOT NULL,

    total_revenue NUMERIC(30,2) NOT NULL,

    PRIMARY KEY (sales_date, city)

);


-- 3. Category-wise Sales Analytics

CREATE TABLE IF NOT EXISTS gold.category_sales (

    sales_date DATE NOT NULL,

    category TEXT NOT NULL,

    total_orders BIGINT NOT NULL,

    total_units_sold BIGINT NOT NULL,

    total_revenue NUMERIC(30,2) NOT NULL,

    PRIMARY KEY (sales_date, category)

);


-- 4. Product-wise Sales Analytics

CREATE TABLE IF NOT EXISTS gold.product_sales (

    sales_date DATE NOT NULL,

    product_id TEXT NOT NULL,

    total_orders BIGINT NOT NULL,

    total_units_sold BIGINT NOT NULL,

    total_revenue NUMERIC(30,2) NOT NULL,

    PRIMARY KEY (sales_date, product_id)

);