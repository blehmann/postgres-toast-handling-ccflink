# PostgreSQL Debezium CDC Testing Setup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a local Docker-based environment for testing Debezium PostgreSQL CDC with Confluent Cloud, demonstrating TOAST behavior with `__debezium_unavailable_value` placeholders.

**Architecture:** Two Docker containers (PostgreSQL + Kafka Connect) with PostgreSQL configured for logical replication, Debezium streaming changes to Confluent Cloud using Avro serialization via Schema Registry, and a test table with large JSONB/TEXT columns to trigger TOAST.

**Tech Stack:** Docker Compose, PostgreSQL 15, Debezium Kafka Connect, Confluent Avro Converters, Confluent Cloud

---

## File Structure

```
postgres-local-cdc/
├── .gitignore                   # Ignore .env and Docker volumes
├── docker-compose.yml           # PostgreSQL + Kafka Connect services
├── .env.example                 # Confluent Cloud credential template
├── postgres/
│   └── init.sql                 # Database, user, table, sample data
├── connector/
│   └── debezium-postgres.json   # Debezium connector configuration
└── README.md                    # Setup and usage documentation
```

**Design notes:**
- `postgres/init.sql`: Single responsibility - initialize database schema and data
- `docker-compose.yml`: Service orchestration with clear environment variable injection
- `connector/debezium-postgres.json`: Connector config as separate artifact for manual deployment
- `.env.example`: Template approach keeps secrets out of version control

---

### Task 1: Create Project Structure and Git Configuration

**Files:**
- Create: `.gitignore`
- Create: `postgres/.gitkeep`
- Create: `connector/.gitkeep`

- [ ] **Step 1: Create directory structure**

```bash
mkdir -p postgres connector
```

- [ ] **Step 2: Create .gitignore file**

Create `.gitignore`:

```gitignore
# Environment variables with secrets
.env

# Docker volumes and data
postgres-data/
connect-data/

# OS files
.DS_Store
Thumbs.db

# IDE files
.idea/
.vscode/
*.swp
*.swo
```

- [ ] **Step 3: Create directory placeholders**

```bash
touch postgres/.gitkeep connector/.gitkeep
```

- [ ] **Step 4: Verify structure**

Run: `tree -a -L 2 -I '.git'`

Expected output:
```
.
├── .gitignore
├── connector
│   └── .gitkeep
├── docs
│   └── superpowers
└── postgres
    └── .gitkeep
```

- [ ] **Step 5: Commit**

```bash
git add .gitignore postgres/.gitkeep connector/.gitkeep
git commit -m "build: create project structure and gitignore

- Add .gitignore for .env and Docker volumes
- Create postgres/ and connector/ directories

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 2: Create PostgreSQL Initialization Script

**Files:**
- Create: `postgres/init.sql`

- [ ] **Step 1: Create database and user setup**

Create `postgres/init.sql` with database and user configuration:

```sql
-- Create database
CREATE DATABASE testdb;

-- Connect to the database
\c testdb

-- Create debezium user with replication privileges
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium_password';

-- Grant privileges
GRANT ALL PRIVILEGES ON DATABASE testdb TO debezium;
GRANT ALL ON SCHEMA public TO debezium;
```

- [ ] **Step 2: Add test table schema**

Append to `postgres/init.sql`:

```sql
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
```

- [ ] **Step 3: Add sample data with TOAST-triggering content**

Append to `postgres/init.sql`:

```sql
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
```

- [ ] **Step 4: Add verification query**

Append to `postgres/init.sql`:

```sql
-- Verify table and data
SELECT 
    id, 
    name, 
    status,
    length(large_json::text) as json_size,
    length(large_text) as text_size
FROM cdc_test_table;
```

- [ ] **Step 5: Verify SQL syntax**

Run: `cat postgres/init.sql | head -20`

Expected: Should see valid SQL starting with CREATE DATABASE

- [ ] **Step 6: Commit**

```bash
git add postgres/init.sql
git commit -m "feat: add PostgreSQL initialization script

- Create testdb database and debezium user with replication privileges
- Create cdc_test_table with standard columns and TOAST columns
- Insert 3 sample rows with ~10KB JSONB and TEXT data
- Add verification query for data size

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 3: Create Docker Compose Configuration

**Files:**
- Create: `docker-compose.yml`

- [ ] **Step 1: Create Docker Compose header and network**

Create `docker-compose.yml`:

```yaml
version: '3.8'

services:
```

- [ ] **Step 2: Add PostgreSQL service configuration**

Append to `docker-compose.yml`:

```yaml
  postgres:
    image: postgres:15
    container_name: postgres
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      # WAL configuration for CDC
      POSTGRES_INITDB_ARGS: "-c wal_level=logical -c max_wal_senders=1 -c max_replication_slots=1"
    command:
      - "postgres"
      - "-c"
      - "wal_level=logical"
      - "-c"
      - "max_wal_senders=1"
      - "-c"
      - "max_replication_slots=1"
    volumes:
      - ./postgres/init.sql:/docker-entrypoint-initdb.d/init.sql
      - postgres-data:/var/lib/postgresql/data
    networks:
      - cdc-network
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 10s
      timeout: 5s
      retries: 5
```

- [ ] **Step 3: Add Kafka Connect service configuration**

Append to `docker-compose.yml`:

```yaml
  connect:
    image: debezium/connect:2.5
    container_name: connect
    ports:
      - "8083:8083"
    environment:
      # Connect worker configuration
      BOOTSTRAP_SERVERS: ${CONFLUENT_BOOTSTRAP_SERVERS}
      GROUP_ID: debezium-cluster
      CONFIG_STORAGE_TOPIC: debezium-configs
      OFFSET_STORAGE_TOPIC: debezium-offsets
      STATUS_STORAGE_TOPIC: debezium-status
      
      # Confluent Cloud authentication
      CONNECT_SECURITY_PROTOCOL: SASL_SSL
      CONNECT_SASL_MECHANISM: PLAIN
      CONNECT_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="${CONFLUENT_API_KEY}" password="${CONFLUENT_API_SECRET}";
      
      # Producer configuration for Confluent Cloud
      CONNECT_PRODUCER_SECURITY_PROTOCOL: SASL_SSL
      CONNECT_PRODUCER_SASL_MECHANISM: PLAIN
      CONNECT_PRODUCER_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="${CONFLUENT_API_KEY}" password="${CONFLUENT_API_SECRET}";
      
      # Consumer configuration for Confluent Cloud
      CONNECT_CONSUMER_SECURITY_PROTOCOL: SASL_SSL
      CONNECT_CONSUMER_SASL_MECHANISM: PLAIN
      CONNECT_CONSUMER_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="${CONFLUENT_API_KEY}" password="${CONFLUENT_API_SECRET}";
      
      # Key and Value converters (Avro)
      CONNECT_KEY_CONVERTER: io.confluent.connect.avro.AvroConverter
      CONNECT_KEY_CONVERTER_SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}
      CONNECT_KEY_CONVERTER_BASIC_AUTH_CREDENTIALS_SOURCE: USER_INFO
      CONNECT_KEY_CONVERTER_BASIC_AUTH_USER_INFO: ${SCHEMA_REGISTRY_API_KEY}:${SCHEMA_REGISTRY_API_SECRET}
      
      CONNECT_VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      CONNECT_VALUE_CONVERTER_SCHEMA_REGISTRY_URL: ${SCHEMA_REGISTRY_URL}
      CONNECT_VALUE_CONVERTER_BASIC_AUTH_CREDENTIALS_SOURCE: USER_INFO
      CONNECT_VALUE_CONVERTER_BASIC_AUTH_USER_INFO: ${SCHEMA_REGISTRY_API_KEY}:${SCHEMA_REGISTRY_API_SECRET}
      
      # Internal converters
      CONNECT_INTERNAL_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_INTERNAL_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      
      # Connect settings
      CONNECT_REST_ADVERTISED_HOST_NAME: connect
      CONNECT_PLUGIN_PATH: /kafka/connect
      CONNECT_LOG4J_ROOT_LOGLEVEL: INFO
      CONNECT_LOG4J_LOGGERS: org.apache.kafka.connect.runtime.rest=WARN,org.reflections=ERROR
    depends_on:
      postgres:
        condition: service_healthy
    networks:
      - cdc-network
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8083/ || exit 1"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
```

- [ ] **Step 4: Add volumes and networks**

Append to `docker-compose.yml`:

```yaml
networks:
  cdc-network:
    driver: bridge

volumes:
  postgres-data:
```

- [ ] **Step 5: Verify Docker Compose syntax**

Run: `docker-compose config`

Expected: Should parse without errors and display the merged configuration

- [ ] **Step 6: Commit**

```bash
git add docker-compose.yml
git commit -m "feat: add Docker Compose configuration

- Configure PostgreSQL with logical replication (wal_level=logical)
- Configure Kafka Connect with Confluent Cloud integration
- Add Avro converters with Schema Registry authentication
- Configure SASL_SSL for Confluent Cloud connection
- Add healthchecks and service dependencies

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 4: Create Environment Variable Template

**Files:**
- Create: `.env.example`

- [ ] **Step 1: Create .env.example with Confluent Cloud configuration**

Create `.env.example`:

```bash
# ==============================================================================
# Confluent Cloud Configuration
# ==============================================================================
# Copy this file to .env and fill in your actual credentials
# DO NOT commit the .env file to version control

# Confluent Cloud Kafka Cluster
# ------------------------------------------------------------------------------
# Format: pkc-xxxxx.<region>.aws.confluent.cloud:9092
CONFLUENT_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092

# Kafka API credentials (create in Confluent Cloud Console > API Keys)
CONFLUENT_API_KEY=<your-kafka-api-key>
CONFLUENT_API_SECRET=<your-kafka-api-secret>

# Confluent Cloud Schema Registry
# ------------------------------------------------------------------------------
# Format: https://psrc-xxxxx.<region>.aws.confluent.cloud
SCHEMA_REGISTRY_URL=https://psrc-xxxxx.us-east-1.aws.confluent.cloud

# Schema Registry API credentials (create in Confluent Cloud Console > Schema Registry > API Keys)
SCHEMA_REGISTRY_API_KEY=<your-sr-api-key>
SCHEMA_REGISTRY_API_SECRET=<your-sr-api-secret>
```

- [ ] **Step 2: Verify .env.example format**

Run: `cat .env.example | grep -E "^[A-Z_]+=" | wc -l`

Expected: Should show 5 (five environment variables defined)

- [ ] **Step 3: Verify .env is gitignored**

Run: `git check-ignore .env`

Expected: `.env` (confirms it's ignored)

- [ ] **Step 4: Commit**

```bash
git add .env.example
git commit -m "feat: add environment variable template

- Add .env.example with Confluent Cloud configuration placeholders
- Include detailed comments for each credential type
- Document format expectations for bootstrap servers and SR URL

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 5: Create Debezium Connector Configuration

**Files:**
- Create: `connector/debezium-postgres.json`

- [ ] **Step 1: Create connector configuration with basic settings**

Create `connector/debezium-postgres.json`:

```json
{
  "name": "postgres-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium_password",
    "database.dbname": "testdb",
    "database.server.name": "postgres_cdc",
    "topic.prefix": "postgres_cdc",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "publication.name": "debezium_publication",
    "publication.autocreate.mode": "filtered",
    "table.include.list": "public.cdc_test_table",
    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter"
  }
}
```

- [ ] **Step 2: Verify JSON syntax**

Run: `cat connector/debezium-postgres.json | python3 -m json.tool > /dev/null && echo "Valid JSON" || echo "Invalid JSON"`

Expected: `Valid JSON`

- [ ] **Step 3: Verify required fields present**

Run: `cat connector/debezium-postgres.json | grep -E "(connector.class|database.hostname|plugin.name)" | wc -l`

Expected: 3 (all three required fields present)

- [ ] **Step 4: Commit**

```bash
git add connector/debezium-postgres.json
git commit -m "feat: add Debezium PostgreSQL connector configuration

- Configure PostgreSQL source connector for testdb database
- Use pgoutput plugin for logical replication
- Set up auto-creation of publication for cdc_test_table
- Configure Avro converters (Schema Registry settings from environment)

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 6: Create README Documentation

**Files:**
- Create: `README.md`

- [ ] **Step 1: Create README header and overview**

Create `README.md`:

```markdown
# PostgreSQL Debezium CDC Testing Setup

Local Docker-based environment for testing Debezium PostgreSQL CDC connector with Confluent Cloud. Demonstrates PostgreSQL TOAST behavior where large column values are replaced with `__debezium_unavailable_value` placeholders in CDC messages.

## Overview

This setup provides:
- PostgreSQL configured for logical replication (CDC)
- Debezium Kafka Connect streaming to Confluent Cloud
- Avro serialization using Confluent Schema Registry
- Test table with TOAST-triggering columns (large JSONB and TEXT)

**TOAST Behavior:** PostgreSQL stores large column values (>2KB) out-of-line. When you UPDATE a row without changing these large columns, they're not included in the WAL, causing Debezium to emit `__debezium_unavailable_value` placeholders.

## Architecture

```
PostgreSQL (WAL) 
  → Debezium Connector (logical replication)
  → Avro Serialization (Schema Registry)
  → Confluent Cloud Topic
```

## Prerequisites

- Docker and Docker Compose installed
- Confluent Cloud account with:
  - Kafka cluster (bootstrap servers endpoint)
  - API key and secret for Kafka cluster
  - Schema Registry enabled (URL and API credentials)

## Quick Start
```

- [ ] **Step 2: Add setup instructions**

Append to `README.md`:

```markdown
### 1. Configure Confluent Cloud Credentials

Copy the environment template and fill in your credentials:

\`\`\`bash
cp .env.example .env
\`\`\`

Edit `.env` with your Confluent Cloud details:
- `CONFLUENT_BOOTSTRAP_SERVERS`: Your cluster's bootstrap servers
- `CONFLUENT_API_KEY` / `CONFLUENT_API_SECRET`: Kafka API credentials
- `SCHEMA_REGISTRY_URL`: Your Schema Registry endpoint
- `SCHEMA_REGISTRY_API_KEY` / `SCHEMA_REGISTRY_API_SECRET`: SR credentials

### 2. Start Services

\`\`\`bash
docker-compose up -d
\`\`\`

Wait for services to be ready (~60 seconds for Kafka Connect):

\`\`\`bash
# Check PostgreSQL
docker exec -it postgres pg_isready -U postgres

# Check Kafka Connect (wait for HTTP 200)
curl http://localhost:8083/
\`\`\`

### 3. Create Debezium Connector

\`\`\`bash
curl -X POST \
  -H "Content-Type: application/json" \
  --data @connector/debezium-postgres.json \
  http://localhost:8083/connectors
\`\`\`

### 4. Verify Setup

Check connector status:

\`\`\`bash
curl http://localhost:8083/connectors/postgres-cdc-connector/status | jq
\`\`\`

Expected: `"state": "RUNNING"`

Check Confluent Cloud:
- Topic created: `postgres_cdc.public.cdc_test_table`
- Schemas registered in Schema Registry
- Initial snapshot messages (3 records from sample data)
```

- [ ] **Step 3: Add TOAST testing section**

Append to `README.md`:

```markdown
## Testing TOAST Behavior

### Step 1: Connect to PostgreSQL

\`\`\`bash
docker exec -it postgres psql -U debezium -d testdb
\`\`\`

### Step 2: Insert a New Row with Large Data

\`\`\`sql
INSERT INTO cdc_test_table (name, status, count, price, large_json, large_text, updated_at)
VALUES (
  'TOAST Test Record',
  'active',
  100,
  99.99,
  jsonb_build_object('data', repeat('x', 10000)),
  repeat('Lorem ipsum dolor sit amet. ', 300),
  NOW()
);
\`\`\`

**Expected CDC Message:** Full record with all column values

### Step 3: Update Only Non-TOAST Column

\`\`\`sql
UPDATE cdc_test_table 
SET status = 'inactive', updated_at = NOW()
WHERE name = 'TOAST Test Record';
\`\`\`

**Expected CDC Message:**
- `status`: `"inactive"` (changed)
- `updated_at`: new timestamp (changed)
- `name`, `count`, `price`: original values (unchanged, not TOASTed)
- `large_json`: `"__debezium_unavailable_value"` (unchanged, TOASTed)
- `large_text`: `"__debezium_unavailable_value"` (unchanged, TOASTed)

### Step 4: Verify in Confluent Cloud

Check the topic `postgres_cdc.public.cdc_test_table` in Confluent Cloud Console:
1. Navigate to Topics > postgres_cdc.public.cdc_test_table
2. Click "Messages" tab
3. Find the UPDATE operation message
4. Verify large_json and large_text show the placeholder value

### Why This Happens

PostgreSQL's TOAST stores large values separately. On UPDATE:
- If the TOASTed column is **changed**: new value included in WAL
- If the TOASTed column is **unchanged**: not included in WAL (optimization)

Debezium can't access the unchanged TOAST value, so it emits the placeholder.
```

- [ ] **Step 4: Add configuration reference**

Append to `README.md`:

```markdown
## Configuration Reference

### Test Table Schema

| Column | Type | Purpose |
|--------|------|---------|
| `id` | SERIAL PRIMARY KEY | Unique identifier |
| `name` | VARCHAR(255) | Standard string field |
| `status` | VARCHAR(50) | Status field (triggers TOAST test) |
| `count` | INTEGER | Integer counter |
| `price` | NUMERIC(10,2) | Decimal/currency field |
| `large_json` | JSONB | ~10KB JSON (triggers TOAST) |
| `large_text` | TEXT | ~10KB text (triggers TOAST) |
| `updated_at` | TIMESTAMP | Update timestamp |

### PostgreSQL Configuration

WAL settings for CDC:
- `wal_level=logical`: Enables logical replication
- `max_wal_senders=1`: Allows Debezium connection
- `max_replication_slots=1`: Permits replication slot

### Connector Configuration

Key settings in `connector/debezium-postgres.json`:
- Plugin: `pgoutput` (native PostgreSQL logical replication)
- Slot: `debezium_slot`
- Publication: `debezium_publication` (auto-created)
- Topic prefix: `postgres_cdc`

Topic naming: `<topic.prefix>.<schema>.<table>`
Example: `postgres_cdc.public.cdc_test_table`
```

- [ ] **Step 5: Add troubleshooting section**

Append to `README.md`:

```markdown
## Troubleshooting

### Check Connector Status

\`\`\`bash
curl http://localhost:8083/connectors/postgres-cdc-connector/status | jq
\`\`\`

### View Logs

\`\`\`bash
# PostgreSQL logs
docker-compose logs postgres

# Kafka Connect logs
docker-compose logs connect -f

# All logs
docker-compose logs -f
\`\`\`

### Delete and Recreate Connector

\`\`\`bash
# Delete connector
curl -X DELETE http://localhost:8083/connectors/postgres-cdc-connector

# Recreate connector
curl -X POST \
  -H "Content-Type: application/json" \
  --data @connector/debezium-postgres.json \
  http://localhost:8083/connectors
\`\`\`

### Common Errors

**Error: "Connection to database failed"**
- Verify PostgreSQL is running: `docker ps | grep postgres`
- Check credentials in connector config match `postgres/init.sql`

**Error: "Schema Registry authentication failed"**
- Verify `.env` has correct Schema Registry credentials
- Test SR access: `curl -u $SCHEMA_REGISTRY_API_KEY:$SCHEMA_REGISTRY_API_SECRET $SCHEMA_REGISTRY_URL/subjects`

**Error: "Connector state: FAILED"**
- Check Connect logs: `docker-compose logs connect`
- Verify Confluent Cloud API key has write permissions

**No messages in Confluent Cloud topic**
- Verify connector is RUNNING: `curl http://localhost:8083/connectors/postgres-cdc-connector/status`
- Check replication slot exists: `docker exec -it postgres psql -U postgres -d testdb -c "SELECT * FROM pg_replication_slots;"`
- Verify publication exists: `docker exec -it postgres psql -U postgres -d testdb -c "SELECT * FROM pg_publication;"`

### Reset Everything

\`\`\`bash
# Stop and remove containers
docker-compose down -v

# Remove volumes (deletes all data)
docker volume rm postgres-local-cdc_postgres-data

# Start fresh
docker-compose up -d
\`\`\`
```

- [ ] **Step 6: Add cleanup section**

Append to `README.md`:

```markdown
## Cleanup

### Stop Services (Preserve Data)

\`\`\`bash
docker-compose stop
\`\`\`

### Stop and Remove Containers (Preserve Data)

\`\`\`bash
docker-compose down
\`\`\`

### Remove Everything (Including Data)

\`\`\`bash
docker-compose down -v
\`\`\`

## Additional Resources

- [Debezium PostgreSQL Connector Documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [PostgreSQL TOAST Documentation](https://www.postgresql.org/docs/current/storage-toast.html)
- [Confluent Cloud Documentation](https://docs.confluent.io/cloud/current/overview.html)
- [Confluent Avro Converter](https://docs.confluent.io/platform/current/schema-registry/connect.html)

## License

This is a testing setup for educational and development purposes.
```

- [ ] **Step 7: Verify README completeness**

Run: `grep -E "^## " README.md`

Expected output should include sections:
- Overview
- Architecture
- Prerequisites
- Quick Start
- Testing TOAST Behavior
- Configuration Reference
- Troubleshooting
- Cleanup
- Additional Resources

- [ ] **Step 8: Commit**

```bash
git add README.md
git commit -m "docs: add comprehensive README

- Add overview and architecture description
- Add quick start guide with setup steps
- Add TOAST behavior testing instructions
- Add configuration reference for table schema and settings
- Add troubleshooting section with common errors
- Add cleanup and additional resources

Co-Authored-By: Claude Sonnet 4.5 <noreply@anthropic.com>"
```

---

### Task 7: Verify Complete Setup

**Files:**
- Verify: All created files

- [ ] **Step 1: Verify all files exist**

Run: `ls -1 {.,postgres,connector}/* 2>/dev/null | grep -E "\.(yml|sql|json|md|example|gitignore)$"`

Expected output should include:
```
./.env.example
./.gitignore
./README.md
./docker-compose.yml
./connector/debezium-postgres.json
./postgres/init.sql
```

- [ ] **Step 2: Verify git status is clean**

Run: `git status --short`

Expected: Empty output (all files committed)

- [ ] **Step 3: Create example .env file for testing (do not commit)**

```bash
cat > .env << 'EOF'
# Example values - replace with your actual Confluent Cloud credentials
CONFLUENT_BOOTSTRAP_SERVERS=pkc-example.us-east-1.aws.confluent.cloud:9092
CONFLUENT_API_KEY=example-key
CONFLUENT_API_SECRET=example-secret
SCHEMA_REGISTRY_URL=https://psrc-example.us-east-1.aws.confluent.cloud
SCHEMA_REGISTRY_API_KEY=example-sr-key
SCHEMA_REGISTRY_API_SECRET=example-sr-secret
EOF
```

- [ ] **Step 4: Verify .env is ignored**

Run: `git status --short`

Expected: Empty output (.env should not appear as untracked)

- [ ] **Step 5: Verify Docker Compose configuration loads**

Run: `docker-compose config > /dev/null 2>&1 && echo "Config OK" || echo "Config ERROR"`

Expected: `Config OK`

Note: May show warnings about missing environment variables - this is expected before filling in .env

- [ ] **Step 6: Generate final project tree**

Run: `tree -I '.git|docs' -L 2`

Expected output:
```
.
├── .env
├── .env.example
├── .gitignore
├── README.md
├── connector
│   ├── .gitkeep
│   └── debezium-postgres.json
├── docker-compose.yml
└── postgres
    ├── .gitkeep
    └── init.sql
```

- [ ] **Step 7: Create setup verification checklist**

Create a final checklist for manual verification (not committed):

```bash
cat > SETUP_CHECKLIST.md << 'EOF'
# Setup Verification Checklist

Before starting the Docker services, verify:

- [ ] `.env` file created from `.env.example`
- [ ] All Confluent Cloud credentials filled in `.env`:
  - [ ] CONFLUENT_BOOTSTRAP_SERVERS
  - [ ] CONFLUENT_API_KEY
  - [ ] CONFLUENT_API_SECRET
  - [ ] SCHEMA_REGISTRY_URL
  - [ ] SCHEMA_REGISTRY_API_KEY
  - [ ] SCHEMA_REGISTRY_API_SECRET
- [ ] Docker and Docker Compose installed
- [ ] Ports 5432 and 8083 available

To test the complete setup:
1. `docker-compose up -d`
2. Wait 60 seconds
3. `curl http://localhost:8083/`
4. `curl -X POST -H "Content-Type: application/json" --data @connector/debezium-postgres.json http://localhost:8083/connectors`
5. Verify in Confluent Cloud console
EOF
```

- [ ] **Step 8: Document completion**

The implementation is complete. All files created:
- `.gitignore`: Ignores .env and Docker volumes
- `postgres/init.sql`: Database, user, table, sample data
- `docker-compose.yml`: PostgreSQL + Kafka Connect services
- `.env.example`: Credential template
- `connector/debezium-postgres.json`: Debezium connector config
- `README.md`: Complete documentation

Next steps (manual):
1. Copy `.env.example` to `.env` and fill in Confluent Cloud credentials
2. Run `docker-compose up -d`
3. Create connector via REST API
4. Test TOAST behavior as documented in README.md

---

## Self-Review Checklist

### Spec Coverage

✅ **PostgreSQL Configuration**
- Task 2: WAL settings via docker-compose.yml command flags
- Task 2: Test table with all specified columns
- Task 2: Database user with replication privileges

✅ **Kafka Connect Configuration**
- Task 3: Kafka Connect service with Confluent Cloud integration
- Task 3: Avro converters with Schema Registry authentication
- Task 5: Debezium connector configuration

✅ **TOAST Demonstration**
- Task 2: Large JSONB and TEXT columns (~10KB)
- Task 6: Testing instructions in README

✅ **File Structure**
- Task 1: All directories created
- Tasks 2-6: All specified files created

✅ **Documentation**
- Task 6: README with all sections from spec
- Task 4: .env.example with detailed comments

### Placeholder Scan

✅ No "TBD", "TODO", or "implement later" found
✅ All code blocks contain complete, runnable code
✅ All commands include expected output
✅ No vague instructions like "add error handling"

### Type Consistency

✅ Table name `cdc_test_table` used consistently
✅ Database name `testdb` used consistently
✅ User `debezium` used consistently
✅ Connector name `postgres-cdc-connector` used consistently
✅ Topic prefix `postgres_cdc` used consistently

### Gaps

None identified - all spec requirements covered.
