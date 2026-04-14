# PostgreSQL CDC TOAST Testing Environment

## Overview

This project provides a local testing environment for PostgreSQL Change Data Capture (CDC) using Debezium and Confluent Cloud. It demonstrates how Debezium handles PostgreSQL TOAST (The Oversized-Attribute Storage Technique) columns during CDC operations.

## Architecture

The setup includes:
- **PostgreSQL 15** with WAL configuration for logical replication
- **Debezium Connect** (2.5) running in standalone mode
- **Confluent Cloud Kafka** cluster for event streaming
- **Confluent Cloud Schema Registry** for Avro schema management

Data flows from PostgreSQL through Debezium to Confluent Cloud topics, with all changes captured as Avro-encoded events.

## Prerequisites

- Docker and Docker Compose installed
- Confluent Cloud account with:
  - Kafka cluster with API credentials
  - Schema Registry with API credentials
- `curl` and `psql` for testing (optional but recommended)

## Quick Start

### 1. Configure Credentials

Copy the environment template and add your Confluent Cloud credentials:

```bash
cp .env.example .env
```

Edit `.env` with your actual values:
- `CONFLUENT_BOOTSTRAP_SERVERS`: Your Confluent Cloud Kafka bootstrap servers
- `CONFLUENT_API_KEY` and `CONFLUENT_API_SECRET`: Kafka API credentials
- `SCHEMA_REGISTRY_URL`: Your Schema Registry endpoint
- `SCHEMA_REGISTRY_API_KEY` and `SCHEMA_REGISTRY_API_SECRET`: Schema Registry credentials

### 2. Start Services

Launch PostgreSQL and Kafka Connect:

```bash
docker-compose up -d
```

Wait for services to become healthy (~60 seconds). Check status:

```bash
docker-compose ps
```

### 3. Create the Debezium Connector

Deploy the PostgreSQL CDC connector:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector/debezium-postgres.json
```

Verify connector status:

```bash
curl http://localhost:8083/connectors/postgres-cdc-connector/status
```

### 4. Verify CDC is Working

Check that the connector created a topic in Confluent Cloud:

```bash
# Using Confluent CLI (if installed)
confluent kafka topic list

# Or check in Confluent Cloud Console
# Topic name: postgres_cdc.public.cdc_test_table
```

## TOAST Testing

The database includes a pre-configured table `cdc_test_table` with TOAST-enabled columns (`large_json` JSONB and `large_text` TEXT). Each initial row contains >10KB of data to trigger TOAST storage.

### Testing TOAST Behavior

#### 1. Connect to PostgreSQL

```bash
docker exec -it postgres psql -U postgres -d testdb
```

#### 2. View Current Data

```sql
SELECT id, name, status, 
       length(large_json::text) as json_size, 
       length(large_text) as text_size 
FROM cdc_test_table;
```

#### 3. Perform Updates

Test different update scenarios:

```sql
-- Update only non-TOAST columns (large_json and large_text unchanged)
UPDATE cdc_test_table 
SET status = 'completed', count = 150 
WHERE id = 1;

-- Update a TOAST column to a new large value
UPDATE cdc_test_table 
SET large_json = jsonb_build_object(
    'metadata', jsonb_build_object('timestamp', NOW(), 'version', '2.0.0'),
    'payload', jsonb_build_object('data', repeat('y', 12000))
)
WHERE id = 2;

-- Update TOAST column to a small value (no longer TOASTed)
UPDATE cdc_test_table 
SET large_text = 'Small text value' 
WHERE id = 3;
```

#### 4. Monitor CDC Events

Check the Confluent Cloud topic `postgres_cdc.public.cdc_test_table` to see how Debezium captures these changes. Look for:
- Full TOAST column values in snapshot events
- TOAST placeholder behavior in UPDATE events (depending on `replica identity`)
- Schema evolution in Schema Registry

## Configuration Reference

### Table Schema

The test table includes these columns:
- `id`: SERIAL PRIMARY KEY
- `name`: VARCHAR(255)
- `status`: VARCHAR(50)
- `count`: INTEGER
- `price`: NUMERIC(10,2)
- `large_json`: JSONB (TOAST-enabled)
- `large_text`: TEXT (TOAST-enabled)
- `updated_at`: TIMESTAMP

### PostgreSQL Configuration

Key WAL settings (configured in `docker-compose.yml`):
- `wal_level=logical`: Enables logical replication
- `max_wal_senders=1`: Allows one replication connection
- `max_replication_slots=1`: Allows one replication slot

### Connector Configuration

Key Debezium settings (in `connector/debezium-postgres.json`):
- `plugin.name: pgoutput`: Uses PostgreSQL's native logical decoding plugin
- `publication.autocreate.mode: filtered`: Auto-creates publication for specified tables
- `table.include.list: public.cdc_test_table`: Captures only the test table
- `key.converter` and `value.converter`: Use Avro with Confluent Schema Registry

## Troubleshooting

### Check Service Health

```bash
# View all service status
docker-compose ps

# Check PostgreSQL logs
docker-compose logs postgres

# Check Connect logs
docker-compose logs connect
```

### Verify Connector Status

```bash
# List all connectors
curl http://localhost:8083/connectors

# Get connector details
curl http://localhost:8083/connectors/postgres-cdc-connector

# Check connector status
curl http://localhost:8083/connectors/postgres-cdc-connector/status
```

### Common Issues

**Connector fails to start:**
- Verify `.env` file has correct Confluent Cloud credentials
- Check that Confluent Cloud cluster is accessible
- Review Connect logs: `docker-compose logs connect`

**No events appearing in Kafka:**
- Verify connector status shows `RUNNING`
- Check replication slot: `SELECT * FROM pg_replication_slots;` in PostgreSQL
- Confirm topic exists in Confluent Cloud
- Check for Schema Registry authentication errors

**TOAST columns showing unexpected behavior:**
- Check table's replica identity: `SELECT relreplident FROM pg_class WHERE relname = 'cdc_test_table';`
- Default (`d`) replica identity only sends changed columns
- Consider using `FULL` replica identity for testing: `ALTER TABLE cdc_test_table REPLICA IDENTITY FULL;`

### Reset Environment

To restart from scratch:

```bash
# Stop and remove containers
docker-compose down -v

# Restart services
docker-compose up -d

# Recreate connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector/debezium-postgres.json
```

## Cleanup

### Stop Services

```bash
docker-compose down
```

### Remove All Data

```bash
docker-compose down -v
```

### Remove Connector (Keep Services Running)

```bash
curl -X DELETE http://localhost:8083/connectors/postgres-cdc-connector
```

### Full Cleanup

```bash
# Stop services and remove volumes
docker-compose down -v

# Remove Docker images (optional)
docker rmi postgres:15 debezium/connect:2.5
```

## Dual Connector Setup

This project now includes two CDC connectors:

### Connector 1: postgres-cdc-connector
- **Table:** `cdc_test_table`
- **Topic:** `postgres_cdc.public.cdc_test_table`
- **Format:** Standard Debezium envelope (includes `before` and `after`)
- **Deployment:** `./create-connector.sh`

### Connector 2: postgres-cdc-connector-2
- **Table:** `cdc_test_table_2`
- **Topic:** `postgres_cdc_2.public.cdc_test_table_2`
- **Format:** Flattened (after-state only, no envelope)
- **Transform:** ExtractNewRecordState SMT
- **Deployment:** `./create-connector-2.sh`

### Key Differences

| Feature | Connector 1 | Connector 2 |
|---------|-------------|-------------|
| Message Format | Envelope with before/after | Flattened row data |
| Before Field | Included | Not present |
| DELETE Handling | `after: null` in envelope | Tombstone (null value) |
| Metadata | Included (LSN, timestamp) | Not included |
| Message Size | Larger | Smaller |

### Quick Start

See [DEPLOYMENT.md](docs/DEPLOYMENT.md) for detailed deployment instructions.

```bash
# Deploy both connectors
docker-compose up -d
./create-connector.sh
./create-connector-2.sh

# Verify
curl http://localhost:8083/connectors/postgres-cdc-connector/status | jq '.connector.state'
curl http://localhost:8083/connectors/postgres-cdc-connector-2/status | jq '.connector.state'
```
