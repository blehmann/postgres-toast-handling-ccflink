# Second CDC Table and After-Only Connector Design

**Date:** 2026-04-13  
**Status:** Approved

## Overview

Add a second Postgres table (`cdc_test_table_2`) with an independent Debezium CDC connector that sends only after-state data (no "before" field) to Confluent Cloud Kafka with `cleanup.policy=delete`.

## Requirements

1. Create `cdc_test_table_2` with identical schema to `cdc_test_table`
2. Create independent Debezium connector with separate replication resources
3. Kafka messages contain only "after" data (flattened row state, no envelope)
4. Kafka topic uses `cleanup.policy=delete` with 7-day retention
5. Tables start empty for manual testing via pgAdmin
6. Provide test data script for reference

## 1. Database Schema Changes

### Modified `init.sql`

**Changes:**
- Remove all existing INSERT statements (lines 36-89)
- Add `cdc_test_table_2` table creation
- Set ownership to `debezium` user
- Force EXTERNAL storage for TOAST columns
- Update verification query to work with both tables

**New table structure:**
```sql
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

ALTER TABLE cdc_test_table_2 OWNER TO debezium;
ALTER SEQUENCE cdc_test_table_2_id_seq OWNER TO debezium;

ALTER TABLE cdc_test_table_2 ALTER COLUMN large_json SET STORAGE EXTERNAL;
ALTER TABLE cdc_test_table_2 ALTER COLUMN large_text SET STORAGE EXTERNAL;
```

Both tables will be created empty on container initialization.

## 2. Connector Configuration

### New Connector: `connector/debezium-postgres-2.json`

**Key configuration:**
```json
{
  "name": "postgres-cdc-connector-2",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "slot.name": "debezium_slot_2",
    "publication.name": "debezium_publication_2",
    "table.include.list": "public.cdc_test_table_2",
    "topic.prefix": "postgres_cdc_2",
    
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    
    "topic.creation.default.cleanup.policy": "delete",
    "topic.creation.default.retention.ms": "604800000"
  }
}
```

**Independent resources:**
- Replication slot: `debezium_slot_2` (separate from `debezium_slot`)
- Publication: `debezium_publication_2` (separate from `debezium_publication`)
- Topic prefix: `postgres_cdc_2` (produces `postgres_cdc_2.public.cdc_test_table_2`)

**ExtractNewRecordState SMT:**
- Removes Debezium envelope structure
- Flattens message to just the row data
- Preserves tombstones for DELETE operations
- Result: messages contain only current row state

### Deployment Script: `create-connector-2.sh`

Independent deployment script that:
- Reads `connector/debezium-postgres-2.json`
- Posts to Kafka Connect REST API at `http://localhost:8083/connectors`
- Verifies deployment status
- Can run independently of first connector

## 3. Test Data File

### New File: `postgres/testdata_table_2.sql`

Copy of `testdata_20.sql` with modifications:
- All `INSERT INTO cdc_test_table` → `INSERT INTO cdc_test_table_2`
- All `UPDATE cdc_test_table` → `UPDATE cdc_test_table_2`
- All `DELETE FROM cdc_test_table` → `DELETE FROM cdc_test_table_2`

Same test coverage:
- 20 INSERT operations
- 3 UPDATE operations (TOAST and non-TOAST column changes)
- 2 DELETE operations
- Mix of active/pending/completed/inactive status values
- TOAST column testing with 10KB+ JSONB and TEXT fields

Provides reference SQL for manual testing via pgAdmin.

## 4. Data Flow and Message Format

### Connector 1 (Existing): Standard Debezium Envelope

```json
{
  "before": {
    "id": 1,
    "name": "Old Name",
    "status": "pending"
  },
  "after": {
    "id": 1,
    "name": "New Name",
    "status": "active"
  },
  "op": "u",
  "ts_ms": 1234567890,
  "source": {
    "version": "2.5.0",
    "connector": "postgresql",
    "lsn": 12345
  }
}
```

### Connector 2 (New): Flattened After-State Only

**For INSERT or UPDATE:**
```json
{
  "id": 1,
  "name": "Record 1",
  "status": "active",
  "count": 100,
  "price": 99.99,
  "large_json": {
    "metadata": {...},
    "payload": {...}
  },
  "large_text": "Lorem ipsum...",
  "updated_at": "2026-04-13T12:00:00Z"
}
```

**For DELETE:**
```json
null
```
(Tombstone message with key only, value is null)

### Key Differences

| Aspect | Connector 1 | Connector 2 |
|--------|-------------|-------------|
| Message structure | Debezium envelope | Flattened row data |
| Before field | Included | Not present |
| After field | Nested in envelope | Flattened to top level |
| Operation type | In `op` field | Inferred (tombstone vs value) |
| Metadata | Included (LSN, timestamp, source) | Lost |
| Message size | Larger | Smaller |
| DELETE handling | `after: null` in envelope | Tombstone (null value) |

## 5. Deployment and Testing

### Deployment Steps

1. **Clean slate preparation:**
   - Delete existing topics in Confluent Cloud
   - Clear Postgres data (or drop/recreate database)

2. **Container rebuild:**
   ```bash
   docker-compose down
   docker-compose up -d postgres
   ```
   - Runs updated `init.sql`
   - Creates both tables empty with proper ownership and TOAST settings

3. **Deploy first connector:**
   ```bash
   ./create-connector.sh
   ```

4. **Deploy second connector:**
   ```bash
   ./create-connector-2.sh
   ```

### Testing Workflow

**Manual SQL execution via pgAdmin:**
- Use `postgres/testdata.sql` for table 1 queries
- Use `postgres/testdata_table_2.sql` for table 2 queries
- Execute INSERT, UPDATE, DELETE statements interactively
- Test TOAST column behavior with large JSON/TEXT values
- Verify CDC capture for all operation types

### Verification Checklist

**Connector health:**
```bash
# Check connector 1 status
curl http://localhost:8083/connectors/postgres-cdc-connector/status

# Check connector 2 status
curl http://localhost:8083/connectors/postgres-cdc-connector-2/status
```

**Confluent Cloud topics:**
- Topic 1: `postgres_cdc.public.cdc_test_table`
- Topic 2: `postgres_cdc_2.public.cdc_test_table_2`

**Message format verification:**
- Table 1 messages: Debezium envelope with `before` and `after` fields
- Table 2 messages: Flattened row data (no envelope)
- DELETE operations in table 2: tombstone messages (null value)

**Topic configuration:**
- `cleanup.policy=delete`
- `retention.ms=604800000` (7 days)
- `replication.factor=3`
- `partitions=6`

**Independence verification:**
- Each connector has separate replication slot in Postgres
- Pause/restart one connector without affecting the other
- Verify separate Kafka Connect offset topics
- Confirm independent failure domains

### Postgres Replication Resources

```sql
-- View replication slots
SELECT slot_name, plugin, slot_type, active 
FROM pg_replication_slots;

-- Expected output:
-- debezium_slot    | pgoutput | logical | true
-- debezium_slot_2  | pgoutput | logical | true

-- View publications
SELECT pubname, pubtable 
FROM pg_publication_tables;

-- Expected output:
-- debezium_publication   | cdc_test_table
-- debezium_publication_2 | cdc_test_table_2
```

## File Changes Summary

### Modified Files
- `postgres/init.sql` - Remove INSERTs, add `cdc_test_table_2` creation

### New Files
- `connector/debezium-postgres-2.json` - Connector config with ExtractNewRecordState SMT
- `create-connector-2.sh` - Independent deployment script for connector 2
- `postgres/testdata_table_2.sql` - Test data reference for table 2

## Trade-offs and Considerations

### Chosen Approach: ExtractNewRecordState SMT

**Benefits:**
- Standard Debezium transform, well-documented
- Smaller message size (no envelope overhead)
- Clean row-level data for consumers
- Natural tombstone handling for DELETEs

**Limitations:**
- Loss of Debezium metadata (LSN, transaction info, operation type)
- Different message format than connector 1 (not consistent)
- Cannot distinguish INSERT from UPDATE in message body
- DELETE operations only identifiable by tombstone (null value)

**When this works well:**
- Consumers only need current row state
- Operation type not required in consumer logic
- Message size is a concern
- Tombstones acceptable for log compaction workflows

### Alternative Not Chosen: Custom Transform to Drop "before"

Would preserve envelope structure but add complexity and still include null "before" field. ExtractNewRecordState is cleaner for the "after-only" requirement.

## Success Criteria

1. Both tables exist in Postgres with identical schemas
2. Both connectors deploy successfully to Kafka Connect
3. Table 1 produces enveloped messages with before/after fields
4. Table 2 produces flattened messages with only row data
5. DELETE operations in table 2 produce tombstones
6. Topics use `cleanup.policy=delete` with 7-day retention
7. Connectors operate independently (separate slots, publications)
8. Manual testing workflow functional via pgAdmin
