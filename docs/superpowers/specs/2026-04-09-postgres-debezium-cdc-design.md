# PostgreSQL Debezium CDC Testing Setup

**Date:** 2026-04-09
**Status:** Approved

## Overview

A local Docker-based environment for testing Debezium PostgreSQL CDC connector with Confluent Cloud, specifically designed to demonstrate PostgreSQL TOAST behavior where large column values are replaced with `__debezium_unavailable_value` placeholders in CDC messages.

## Goals

1. Provide a simple, reproducible local PostgreSQL instance configured for CDC
2. Capture changes using Debezium connector and stream to Confluent Cloud
3. Serialize data as Avro using Confluent Cloud Schema Registry
4. Demonstrate TOAST behavior with large JSONB and TEXT columns
5. Maintain clear separation between components for easy debugging

## Architecture

### Components

1. **PostgreSQL Container**
   - Official PostgreSQL Docker image
   - Configured for logical replication
   - Contains test table with TOAST-triggering columns

2. **Kafka Connect Container**
   - Debezium Kafka Connect image (includes PostgreSQL connector)
   - Standalone mode (sufficient for testing)
   - Configured with Confluent Avro converters
   - Exposes REST API on port 8083

3. **Confluent Cloud Integration**
   - Target Kafka cluster for CDC events
   - Schema Registry for Avro schema management
   - User-provided credentials via environment variables

### Data Flow

```
PostgreSQL (WAL) 
  → Debezium Connector (logical replication slot)
  → Avro Serialization (with Schema Registry)
  → Confluent Cloud Topic
```

## PostgreSQL Configuration

### WAL Settings

- `wal_level=logical` - Enables logical decoding for CDC
- `max_wal_senders=1` - Allows Debezium replication connection
- `max_replication_slots=1` - Permits Debezium replication slot

### Test Table Schema

Table: `cdc_test_table`

| Column | Type | Purpose |
|--------|------|---------|
| `id` | SERIAL PRIMARY KEY | Unique identifier |
| `name` | VARCHAR(255) | Standard string field |
| `status` | VARCHAR(50) | Enum-like status field |
| `count` | INTEGER | Standard integer counter |
| `price` | NUMERIC(10,2) | Decimal for currency/precision |
| `large_json` | JSONB | ~10KB JSON document (triggers TOAST) |
| `large_text` | TEXT | ~10KB text string (triggers TOAST) |
| `updated_at` | TIMESTAMP | Last update timestamp |

### TOAST Behavior

PostgreSQL's TOAST (The Oversized-Attribute Storage Technique) stores large column values out-of-line when they exceed ~2KB. When an UPDATE statement changes only non-TOAST columns (e.g., `status`, `updated_at`), the unchanged TOAST values are not included in the WAL. This causes Debezium to emit the placeholder string `__debezium_unavailable_value` for those columns in the CDC message.

**Example Test Scenario:**
1. Insert row with large JSON/text data (>10KB each)
2. Update only the `status` column
3. CDC message will show:
   - `status` = new value
   - `large_json` = `"__debezium_unavailable_value"`
   - `large_text` = `"__debezium_unavailable_value"`

### Database User

A dedicated `debezium` user will be created with:
- `REPLICATION` privilege
- `LOGIN` privilege
- Access to the test database

## Kafka Connect and Debezium Configuration

### Connector Settings

**Basic Configuration:**
- Connector class: `io.debezium.connector.postgresql.PostgresConnector`
- Connector name: `postgres-cdc-connector`
- Database hostname: `postgres` (container name)
- Database port: `5432`
- Database name: `testdb`
- Database user: `debezium`
- Plugin name: `pgoutput` (native PostgreSQL logical replication)
- Slot name: `debezium_slot`
- Publication name: `debezium_publication` (auto-created)

**Avro Serialization:**

Key Converter:
- `key.converter=io.confluent.connect.avro.AvroConverter`
- `key.converter.schema.registry.url=<Confluent Cloud SR URL>`
- `key.converter.basic.auth.credentials.source=USER_INFO`
- `key.converter.basic.auth.user.info=<SR_API_KEY>:<SR_API_SECRET>`

Value Converter:
- `value.converter=io.confluent.connect.avro.AvroConverter`
- `value.converter.schema.registry.url=<Confluent Cloud SR URL>`
- `value.converter.basic.auth.credentials.source=USER_INFO`
- `value.converter.basic.auth.user.info=<SR_API_KEY>:<SR_API_SECRET>`

**Confluent Cloud Connection:**
- `bootstrap.servers=<Confluent Cloud bootstrap servers>`
- `security.protocol=SASL_SSL`
- `sasl.mechanism=PLAIN`
- `sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="<API_KEY>" password="<API_SECRET>";`

**Topic Configuration:**
- Topic naming: `<server.name>.<database>.<schema>.<table>`
- Example: `postgres_cdc.testdb.public.cdc_test_table`
- Topics auto-created by connector

### Kafka Connect Container Configuration

The container will be configured with:
- Port mapping: `8083:8083` (REST API)
- Environment variables for Connect worker configuration
- Confluent Avro converter libraries (included in Debezium image)
- Connected to same Docker network as PostgreSQL

## File Structure

```
postgres-local-cdc/
├── docker-compose.yml           # Defines PostgreSQL and Kafka Connect services
├── .env.example                 # Template for Confluent Cloud credentials
├── .gitignore                   # Ignore .env file
├── postgres/
│   └── init.sql                 # Creates test table, user, and sample data
├── connector/
│   └── debezium-postgres.json   # Connector configuration template
└── README.md                    # Setup and usage instructions
```

## Setup Process

### Prerequisites
- Docker and Docker Compose installed
- Confluent Cloud cluster with:
  - Bootstrap servers endpoint
  - API key and secret
  - Schema Registry URL
  - Schema Registry API key and secret

### Steps

1. **Configure Credentials:**
   - Copy `.env.example` to `.env`
   - Fill in Confluent Cloud credentials

2. **Start Services:**
   ```bash
   docker-compose up -d
   ```

3. **Wait for Services:**
   - PostgreSQL: ~10 seconds
   - Kafka Connect: ~30 seconds (check with `curl http://localhost:8083/`)

4. **Create Connector:**
   ```bash
   curl -X POST \
     -H "Content-Type: application/json" \
     --data @connector/debezium-postgres.json \
     http://localhost:8083/connectors
   ```

5. **Verify:**
   - Check connector status: `curl http://localhost:8083/connectors/postgres-cdc-connector/status`
   - Check Confluent Cloud for topic creation
   - Check Schema Registry for schema registration

## Testing TOAST Behavior

### Initial Insert
```sql
-- Connect to PostgreSQL container
docker exec -it postgres psql -U debezium -d testdb

-- Insert row with large data
INSERT INTO cdc_test_table (name, status, count, price, large_json, large_text, updated_at)
VALUES (
  'Test Record',
  'active',
  100,
  99.99,
  -- ~10KB JSON
  (SELECT jsonb_build_object('data', repeat('x', 10000))::jsonb),
  -- ~10KB text
  repeat('Lorem ipsum dolor sit amet. ', 300),
  NOW()
);
```

### Trigger TOAST Behavior
```sql
-- Update only non-TOAST column
UPDATE cdc_test_table 
SET status = 'inactive', updated_at = NOW()
WHERE id = 1;
```

**Expected Result:**
The CDC message for this UPDATE will contain:
- Changed fields: `status`, `updated_at` (new values)
- Unchanged TOAST fields: `large_json`, `large_text` (value = `"__debezium_unavailable_value"`)
- Other fields: `name`, `count`, `price` (original values, not TOASTed)

## Documentation

### README.md Sections

1. **Overview** - Brief description of the setup
2. **Prerequisites** - Required tools and Confluent Cloud setup
3. **Quick Start** - Step-by-step setup instructions
4. **Configuration** - Environment variable descriptions
5. **Testing TOAST Behavior** - SQL examples and expected results
6. **Troubleshooting:**
   - Checking connector status
   - Viewing logs: `docker-compose logs -f connect`
   - Deleting connector: `curl -X DELETE http://localhost:8083/connectors/postgres-cdc-connector`
   - Recreating connector
   - Common errors and solutions
7. **Cleanup** - Stopping and removing containers

### .env.example Template

```
# Confluent Cloud Kafka Cluster
CONFLUENT_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
CONFLUENT_API_KEY=<your-kafka-api-key>
CONFLUENT_API_SECRET=<your-kafka-api-secret>

# Confluent Cloud Schema Registry
SCHEMA_REGISTRY_URL=https://psrc-xxxxx.us-east-1.aws.confluent.cloud
SCHEMA_REGISTRY_API_KEY=<your-sr-api-key>
SCHEMA_REGISTRY_API_SECRET=<your-sr-api-secret>

# PostgreSQL Database
POSTGRES_DB=testdb
POSTGRES_USER=debezium
POSTGRES_PASSWORD=debezium_password
```

## Observability

**Basic logging approach:**
- Container logs via `docker-compose logs`
- Kafka Connect REST API for connector status
- No additional monitoring tools

**Key endpoints:**
- Connector status: `GET http://localhost:8083/connectors/postgres-cdc-connector/status`
- Connector config: `GET http://localhost:8083/connectors/postgres-cdc-connector/config`
- All connectors: `GET http://localhost:8083/connectors`

**Log locations:**
- PostgreSQL: `docker-compose logs postgres`
- Kafka Connect: `docker-compose logs connect`

## Non-Goals

- Production-ready deployment (this is for local testing only)
- High availability or clustering
- Automated connector creation (manual step maintains clarity)
- Monitoring dashboards or metrics collection
- Multiple connectors or databases

## Future Enhancements (Not in Scope)

- Automated connector deployment via init container
- Additional test tables with different TOAST scenarios
- Schema evolution testing
- Performance testing with large datasets
- Integration tests
