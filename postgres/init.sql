-- Create database
CREATE DATABASE testdb;

-- Connect to the database
\c testdb

-- Create debezium user with replication privileges
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium_password';

-- Grant privileges
GRANT ALL PRIVILEGES ON DATABASE testdb TO debezium;
GRANT ALL ON SCHEMA public TO debezium;

-- Create test table with TOAST-triggering columns
CREATE TABLE cdc_test_table (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255),
    status VARCHAR(50),
    count INTEGER,
    price NUMERIC(10,2),
    large_json JSONB,
    large_text TEXT,
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Change table ownership to debezium user (required for publication creation)
ALTER TABLE cdc_test_table OWNER TO debezium;
ALTER SEQUENCE cdc_test_table_id_seq OWNER TO debezium;

-- Force EXTERNAL storage for TOAST columns (no compression, out-of-line storage)
-- This ensures unchanged TOAST values are NOT included in WAL during updates
ALTER TABLE cdc_test_table ALTER COLUMN large_json SET STORAGE EXTERNAL;
ALTER TABLE cdc_test_table ALTER COLUMN large_text SET STORAGE EXTERNAL;

-- Create second test table with identical schema
CREATE TABLE cdc_test_table_2 (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255),
    status VARCHAR(50),
    count INTEGER,
    price NUMERIC(10,2),
    large_json JSONB,
    large_text TEXT,
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Change table ownership to debezium user (required for publication creation)
ALTER TABLE cdc_test_table_2 OWNER TO debezium;
ALTER SEQUENCE cdc_test_table_2_id_seq OWNER TO debezium;

-- Force EXTERNAL storage for TOAST columns (no compression, out-of-line storage)
-- This ensures unchanged TOAST values are NOT included in WAL during updates
ALTER TABLE cdc_test_table_2 ALTER COLUMN large_json SET STORAGE EXTERNAL;
ALTER TABLE cdc_test_table_2 ALTER COLUMN large_text SET STORAGE EXTERNAL;

-- Verify both tables
SELECT
    'cdc_test_table' as table_name,
    COUNT(*) as record_count
FROM cdc_test_table
UNION ALL
SELECT
    'cdc_test_table_2' as table_name,
    COUNT(*) as record_count
FROM cdc_test_table_2;
