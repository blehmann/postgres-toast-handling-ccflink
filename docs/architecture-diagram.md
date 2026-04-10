# PostgreSQL Debezium CDC Architecture

## System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            LOCAL DOCKER ENVIRONMENT                          │
│                                                                              │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │ PostgreSQL 15 Container                                               │  │
│  │                                                                        │  │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │  │
│  │  │ Database: testdb                                                 │ │  │
│  │  │ User: debezium (REPLICATION privilege)                          │ │  │
│  │  │                                                                  │ │  │
│  │  │  Table: cdc_test_table                                          │ │  │
│  │  │  ├─ id (PK)                                                     │ │  │
│  │  │  ├─ name, status, count, price                                 │ │  │
│  │  │  ├─ large_json (JSONB) ← STORAGE EXTERNAL                      │ │  │
│  │  │  └─ large_text (TEXT)  ← STORAGE EXTERNAL                      │ │  │
│  │  └─────────────────────────────────────────────────────────────────┘ │  │
│  │                                                                        │  │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │  │
│  │  │ Write-Ahead Log (WAL)                                           │ │  │
│  │  │ wal_level=logical                                               │ │  │
│  │  │                                                                  │ │  │
│  │  │ When UPDATE changes only status:                                │ │  │
│  │  │  ✓ id, name, status, count, price → IN WAL                     │ │  │
│  │  │  ✗ large_json, large_text → NOT IN WAL (TOASTed)               │ │  │
│  │  └─────────────────────────────────────────────────────────────────┘ │  │
│  │                                                                        │  │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │  │
│  │  │ Replication Slot: debezium_slot                                 │ │  │
│  │  │ Publication: debezium_publication                               │ │  │
│  │  │ Plugin: pgoutput (native logical replication)                   │ │  │
│  │  └─────────────────────────────────────────────────────────────────┘ │  │
│  └────────────────────────────────┬───────────────────────────────────────┘  │
│                                   │                                          │
│                                   │ Logical Replication Stream               │
│                                   │ (reads from WAL via replication slot)    │
│                                   ▼                                          │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │ Kafka Connect Container (Confluent Platform 7.7.0)                   │  │
│  │                                                                        │  │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │  │
│  │  │ Debezium PostgreSQL Connector 3.2.6                             │ │  │
│  │  │                                                                  │ │  │
│  │  │ Reads changes from WAL:                                         │ │  │
│  │  │  ├─ Snapshot: Initial table state                              │ │  │
│  │  │  └─ Streaming: Ongoing changes                                 │ │  │
│  │  │                                                                  │ │  │
│  │  │ Handles missing TOAST values:                                   │ │  │
│  │  │  IF (column not in WAL):                                        │ │  │
│  │  │    value = "__debezium_unavailable_value"                       │ │  │
│  │  └─────────────────────────────────────────────────────────────────┘ │  │
│  │                                   │                                    │  │
│  │                                   │ Connect Records                    │  │
│  │                                   ▼                                    │  │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │  │
│  │  │ Avro Converter                                                   │ │  │
│  │  │  ├─ Serializes key to Avro                                      │ │  │
│  │  │  └─ Serializes value to Avro                                    │ │  │
│  │  └─────────────────────────────────────────────────────────────────┘ │  │
│  └────────────────────────────────┬───────────────────────────────────────┘  │
└───────────────────────────────────┼──────────────────────────────────────────┘
                                    │
                                    │ SASL_SSL Connection
                                    │ (Kafka Protocol + Avro)
                                    │
┌───────────────────────────────────▼──────────────────────────────────────────┐
│                          CONFLUENT CLOUD                                      │
│                                                                               │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │ Schema Registry (psrc-228701.us-east-1.aws.confluent.cloud)             │ │
│  │                                                                           │ │
│  │  Registered Schemas:                                                     │ │
│  │  ├─ postgres_cdc.public.cdc_test_table-key (Avro)                       │ │
│  │  └─ postgres_cdc.public.cdc_test_table-value (Avro)                     │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
│                                                                               │
│  ┌─────────────────────────────────────────────────────────────────────────┐ │
│  │ Kafka Cluster: lkc-7rg9dj                                                │ │
│  │                                                                           │ │
│  │  Topic: postgres_cdc.public.cdc_test_table                               │ │
│  │  ├─ Partitions: 1                                                        │ │
│  │  ├─ Replication Factor: 3                                                │ │
│  │  ├─ Cleanup Policy: compact                                              │ │
│  │  └─ Format: Avro (with Schema Registry)                                  │ │
│  │                                                                           │ │
│  │  Internal Topics (Kafka Connect state):                                  │ │
│  │  ├─ debezium-configs                                                     │ │
│  │  ├─ debezium-offsets                                                     │ │
│  │  └─ debezium-status                                                      │ │
│  └─────────────────────────────────────────────────────────────────────────┘ │
└───────────────────────────────────────────────────────────────────────────────┘
```

## Data Flow Example: TOAST Placeholder Behavior

```
┌─────────────────────────────────────────────────────────────────────────────┐
│ 1. Initial INSERT                                                            │
└─────────────────────────────────────────────────────────────────────────────┘

PostgreSQL Table:
┌────┬────────┬────────┬─────────────┬─────────────┐
│ id │ status │  name  │ large_json  │ large_text  │
├────┼────────┼────────┼─────────────┼─────────────┤
│ 1  │ active │ Test 1 │ {10KB JSON} │ {10KB text} │
└────┴────────┴────────┴─────────────┴─────────────┘

WAL Entry:
  ✓ All columns included (initial write)

CDC Message (Avro):
{
  "before": null,
  "after": {
    "id": 1,
    "status": "active",
    "name": "Test 1",
    "large_json": "{...10KB of JSON...}",
    "large_text": "Lorem ipsum...10KB...",
    "updated_at": "2026-04-09T..."
  },
  "op": "c"  // CREATE
}

┌─────────────────────────────────────────────────────────────────────────────┐
│ 2. UPDATE (only status column)                                              │
└─────────────────────────────────────────────────────────────────────────────┘

SQL:
UPDATE cdc_test_table 
SET status = 'completed', updated_at = NOW() 
WHERE id = 1;

PostgreSQL Storage:
┌────┬───────────┬────────┬──────────────────┬──────────────────┐
│ id │  status   │  name  │   large_json     │   large_text     │
├────┼───────────┼────────┼──────────────────┼──────────────────┤
│ 1  │ completed │ Test 1 │ <TOAST pointer>  │ <TOAST pointer>  │
└────┴───────────┴────────┴──────────────────┴──────────────────┘
                             │                  │
                             │                  │
                  ┌──────────▼──────────┬───────▼──────────┐
                  │ TOAST Table         │ TOAST Table      │
                  │ {10KB JSON}         │ {10KB text}      │
                  │ (unchanged)         │ (unchanged)      │
                  └─────────────────────┴──────────────────┘

WAL Entry:
  ✓ id = 1
  ✓ status = "completed"
  ✓ name = "Test 1"
  ✓ updated_at = "2026-04-09T..."
  ✗ large_json → NOT INCLUDED (TOAST pointer unchanged)
  ✗ large_text → NOT INCLUDED (TOAST pointer unchanged)

Debezium Processing:
  - Reads WAL entry
  - Detects missing columns: large_json, large_text
  - Substitutes placeholder: "__debezium_unavailable_value"

CDC Message (Avro):
{
  "before": {
    "id": 1,
    "status": "active",
    "name": "Test 1",
    "large_json": "{...10KB of JSON...}",
    "large_text": "Lorem ipsum...10KB...",
    "updated_at": "2026-04-09T..."
  },
  "after": {
    "id": 1,
    "status": "completed",                          ← Changed
    "name": "Test 1",
    "large_json": "__debezium_unavailable_value",   ← Placeholder!
    "large_text": "__debezium_unavailable_value",   ← Placeholder!
    "updated_at": "2026-04-10T..."                  ← Changed
  },
  "op": "u"  // UPDATE
}

Kafka Topic (after compaction):
  Key: {"id": 1}
  Value: Latest state with placeholders
```

## Key Configuration Parameters

| Component | Setting | Value | Purpose |
|-----------|---------|-------|---------|
| **PostgreSQL** | `wal_level` | `logical` | Enable logical replication for CDC |
| | `max_wal_senders` | `3` | Allow replication connections |
| | `max_replication_slots` | `3` | Support replication slots |
| | `large_json STORAGE` | `EXTERNAL` | Force out-of-line TOAST storage |
| | `large_text STORAGE` | `EXTERNAL` | Force out-of-line TOAST storage |
| **Debezium** | `plugin.name` | `pgoutput` | Native PostgreSQL logical replication |
| | `slot.name` | `debezium_slot` | Replication slot identifier |
| | `publication.name` | `debezium_publication` | Publication for filtered replication |
| | `publication.autocreate.mode` | `filtered` | Auto-create publication for specified tables |
| **Kafka Connect** | `key.converter` | `AvroConverter` | Serialize keys as Avro |
| | `value.converter` | `AvroConverter` | Serialize values as Avro |
| **Kafka Topic** | `cleanup.policy` | `compact` | Maintain latest state per key |
| | `partitions` | `1` | Single partition for ordered processing |
| | `replication.factor` | `3` | Confluent Cloud default |

## TOAST Behavior Conditions

The `__debezium_unavailable_value` placeholder appears when:

1. ✅ Column is stored using TOAST (size > ~2KB after compression)
2. ✅ Column storage strategy is `EXTERNAL` (no inline storage)
3. ✅ UPDATE does not modify the TOASTed column
4. ✅ PostgreSQL WAL omits unchanged TOAST values (performance optimization)
5. ✅ Debezium cannot read the value from WAL

To force this behavior:
```sql
ALTER TABLE table_name ALTER COLUMN column_name SET STORAGE EXTERNAL;
```
