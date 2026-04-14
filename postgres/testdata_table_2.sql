-- Test data for cdc_test_table_2
-- This is a copy of testdata_20.sql with table references changed to cdc_test_table_2
-- Use this as a reference for manual testing via pgAdmin

-- Insert 20 order records with large TOAST data for CDC testing

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 001',
    'pending',
    150,
    1299.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-001'),
        'payload', jsonb_build_object('data', repeat('A', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 002',
    'pending',
    275,
    2499.50,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-002'),
        'payload', jsonb_build_object('data', repeat('B', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 003',
    'active',
    890,
    549.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-003'),
        'payload', jsonb_build_object('data', repeat('C', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 004',
    'completed',
    1024,
    99.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-004'),
        'payload', jsonb_build_object('data', repeat('D', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 005',
    'pending',
    512,
    199.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-005'),
        'payload', jsonb_build_object('data', repeat('E', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 006',
    'active',
    768,
    3499.00,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-006'),
        'payload', jsonb_build_object('data', repeat('F', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 007',
    'pending',
    333,
    899.50,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-007'),
        'payload', jsonb_build_object('data', repeat('G', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 008',
    'completed',
    445,
    1899.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-008'),
        'payload', jsonb_build_object('data', repeat('H', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 009',
    'pending',
    621,
    449.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-009'),
        'payload', jsonb_build_object('data', repeat('I', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 010',
    'active',
    234,
    149.50,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-010'),
        'payload', jsonb_build_object('data', repeat('J', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 011',
    'pending',
    987,
    299.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-011'),
        'payload', jsonb_build_object('data', repeat('K', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 012',
    'completed',
    156,
    2999.00,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-012'),
        'payload', jsonb_build_object('data', repeat('L', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 013',
    'pending',
    423,
    699.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-013'),
        'payload', jsonb_build_object('data', repeat('M', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 014',
    'active',
    789,
    199.50,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-014'),
        'payload', jsonb_build_object('data', repeat('N', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 015',
    'pending',
    645,
    1599.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-015'),
        'payload', jsonb_build_object('data', repeat('O', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 016',
    'completed',
    321,
    499.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-016'),
        'payload', jsonb_build_object('data', repeat('P', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 017',
    'pending',
    567,
    3999.50,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-017'),
        'payload', jsonb_build_object('data', repeat('Q', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 018',
    'active',
    834,
    899.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-018'),
        'payload', jsonb_build_object('data', repeat('R', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 019',
    'pending',
    712,
    1299.00,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-019'),
        'payload', jsonb_build_object('data', repeat('S', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

INSERT INTO cdc_test_table_2 (name, status, count, price, large_json, large_text)
VALUES (
    'Order 020',
    'completed',
    456,
    2199.99,
    jsonb_build_object(
        'metadata', jsonb_build_object('timestamp', NOW(), 'version', '1.0.0', 'order_id', 'ORD-020'),
        'payload', jsonb_build_object('data', repeat('T', 10000), 'checksum', md5(random()::text)),
        'description', repeat('Order details with customer and shipping information. ', 250)
    ),
    repeat('Complete order record including line items and payment details. ', 400)
);

-- Verify the inserts
SELECT COUNT(*) as total_records FROM cdc_test_table_2;

SELECT id, name, status, length(large_json::text) as json_size, length(large_text) as text_size
FROM cdc_test_table_2
ORDER BY id;
