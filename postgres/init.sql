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

-- Grant table permissions to debezium user
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE cdc_test_table TO debezium;
GRANT USAGE, SELECT ON SEQUENCE cdc_test_table_id_seq TO debezium;

-- Insert sample rows with large JSONB and TEXT data (>10KB each to trigger TOAST)
INSERT INTO cdc_test_table (name, status, count, price, large_json, large_text, updated_at)
VALUES (
    'Sample Record 1',
    'active',
    100,
    99.99,
    -- ~10KB JSON document
    jsonb_build_object(
        'metadata', jsonb_build_object(
            'timestamp', NOW(),
            'version', '1.0.0',
            'environment', 'test'
        ),
        'payload', repeat('{"key": "value", "index": 12345, "data": "x"} ', 400)::jsonb,
        'description', repeat('Large JSON field for TOAST testing. ', 200)
    ),
    -- ~10KB text string
    repeat('Lorem ipsum dolor sit amet, consectetur adipiscing elit. ', 300),
    NOW()
),
(
    'Sample Record 2',
    'pending',
    50,
    149.50,
    jsonb_build_object(
        'metadata', jsonb_build_object(
            'timestamp', NOW(),
            'version', '1.0.0',
            'environment', 'test'
        ),
        'payload', repeat('{"key": "value", "index": 67890, "data": "y"} ', 400)::jsonb,
        'description', repeat('Another large JSON field for TOAST testing. ', 200)
    ),
    repeat('Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. ', 300),
    NOW()
),
(
    'Sample Record 3',
    'inactive',
    200,
    299.99,
    jsonb_build_object(
        'metadata', jsonb_build_object(
            'timestamp', NOW(),
            'version', '1.0.0',
            'environment', 'test'
        ),
        'payload', repeat('{"key": "value", "index": 11111, "data": "z"} ', 400)::jsonb,
        'description', repeat('Third large JSON field for TOAST testing. ', 200)
    ),
    repeat('Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris. ', 300),
    NOW()
);

-- Verify table and data
SELECT
    id,
    name,
    status,
    length(large_json::text) as json_size,
    length(large_text) as text_size
FROM cdc_test_table;
