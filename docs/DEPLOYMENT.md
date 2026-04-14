# Deployment Guide

## Prerequisites

1. Environment variables configured in `.env`:
   - CONFLUENT_BOOTSTRAP_SERVERS
   - CONFLUENT_API_KEY
   - CONFLUENT_API_SECRET
   - SCHEMA_REGISTRY_URL
   - SCHEMA_REGISTRY_API_KEY
   - SCHEMA_REGISTRY_API_SECRET

2. Docker and Docker Compose installed

## Clean Slate Deployment

### 1. Stop and Remove Existing Containers

```bash
docker-compose down -v
```

### 2. Delete Existing Topics in Confluent Cloud

Using Confluent Cloud UI or CLI, delete:
- `postgres_cdc.public.cdc_test_table` (if exists)
- `postgres_cdc_2.public.cdc_test_table_2` (if exists)
- Any Connect internal topics: `debezium-configs`, `debezium-offsets`, `debezium-status`

### 3. Start PostgreSQL

```bash
docker-compose up -d postgres
```

Wait for PostgreSQL to be healthy:
```bash
docker-compose ps postgres
```

Expected: Status shows "healthy"

### 4. Verify Database Initialization

```bash
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename;"
```

Expected output:
```
     tablename      
--------------------
 cdc_test_table
 cdc_test_table_2
(2 rows)
```

### 5. Verify Table Ownership

```bash
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename;"
```

Expected: Both tables owned by `debezium`

### 6. Start Kafka Connect

```bash
docker-compose up -d connect
```

Wait for Connect to be ready (60-90 seconds):
```bash
while ! curl -s http://localhost:8083/ > /dev/null; do
    echo "Waiting for Kafka Connect..."
    sleep 5
done
echo "Kafka Connect is ready"
```

### 7. Deploy First Connector

```bash
./create-connector.sh
```

Expected: JSON response with connector configuration

### 8. Verify First Connector Status

```bash
curl -s http://localhost:8083/connectors/postgres-cdc-connector/status | jq
```

Expected: `"state": "RUNNING"` for connector and task

### 9. Deploy Second Connector

```bash
./create-connector-2.sh
```

Expected: JSON response with connector configuration

### 10. Verify Second Connector Status

```bash
curl -s http://localhost:8083/connectors/postgres-cdc-connector-2/status | jq
```

Expected: `"state": "RUNNING"` for connector and task

### 11. Verify Replication Slots

```bash
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT slot_name, plugin, slot_type, active FROM pg_replication_slots ORDER BY slot_name;"
```

Expected:
```
    slot_name    | plugin  | slot_type | active 
-----------------+---------+-----------+--------
 debezium_slot   | pgoutput| logical   | t
 debezium_slot_2 | pgoutput| logical   | t
(2 rows)
```

### 12. Verify Publications

```bash
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT pubname, schemaname, tablename FROM pg_publication_tables ORDER BY pubname, tablename;"
```

Expected:
```
       pubname        | schemaname |   tablename      
----------------------+------------+------------------
 debezium_publication | public     | cdc_test_table
 debezium_publication_2| public    | cdc_test_table_2
(2 rows)
```

## Testing

### Manual SQL Execution via pgAdmin

1. Connect to PostgreSQL:
   - Host: localhost
   - Port: 5432
   - Database: testdb
   - Username: postgres
   - Password: postgres

2. For `cdc_test_table`:
   - Use `postgres/testdata.sql` as reference
   - Execute INSERT, UPDATE, DELETE statements

3. For `cdc_test_table_2`:
   - Use `postgres/testdata_table_2.sql` as reference
   - Execute INSERT, UPDATE, DELETE statements

### Verify Kafka Messages

In Confluent Cloud UI:

**Topic 1: `postgres_cdc.public.cdc_test_table`**
- Message format: Debezium envelope with `before` and `after` fields
- Schema includes operation type (`op`), timestamp, source metadata

**Topic 2: `postgres_cdc_2.public.cdc_test_table_2`**
- Message format: Flattened row data (no envelope)
- Schema contains only table columns
- DELETE operations produce tombstones (null value with key)

### Verify Topic Configuration

In Confluent Cloud UI, check topic configurations:
- `cleanup.policy` = `delete`
- `retention.ms` = `604800000` (7 days)
- `replication.factor` = `3`
- `num.partitions` = `6`

## Troubleshooting

### Connector Fails to Start

Check logs:
```bash
curl -s http://localhost:8083/connectors/postgres-cdc-connector-2/status | jq '.tasks[0].trace'
```

### Replication Slot Not Created

Verify WAL level:
```bash
docker-compose exec postgres psql -U postgres -c "SHOW wal_level;"
```

Expected: `logical`

### No Messages in Kafka

1. Check connector is running
2. Verify data exists in table
3. Check Connect logs:
   ```bash
   docker-compose logs connect
   ```

## Cleanup

To completely reset:

```bash
# Stop all containers and remove volumes
docker-compose down -v

# Delete topics in Confluent Cloud

# Restart fresh
docker-compose up -d
```
