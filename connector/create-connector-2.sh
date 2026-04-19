#!/bin/bash
# Script to create second Debezium connector with environment variable substitution

# Load environment variables from .env file
set -a
source .env
set +a

# Substitute environment variables in the connector config and post it
envsubst < connector/debezium-postgres-2.json | curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @-

echo ""
echo "Connector created. Check status with:"
echo "curl http://localhost:8083/connectors/postgres-cdc-connector-2/status | jq"
