#!/bin/bash
set -e

# Load environment variables from .env file
if [ -f .env ]; then
  export $(grep -v '^#' .env | xargs)
fi

# Create connector configuration with environment variable substitution
cat connector/debezium-postgres.json | \
  sed "s|\${env:SCHEMA_REGISTRY_URL}|${SCHEMA_REGISTRY_URL}|g" | \
  sed "s|\${env:SCHEMA_REGISTRY_API_KEY}|${SCHEMA_REGISTRY_API_KEY}|g" | \
  sed "s|\${env:SCHEMA_REGISTRY_API_SECRET}|${SCHEMA_REGISTRY_API_SECRET}|g" | \
  curl -X POST \
    -H "Content-Type: application/json" \
    --data @- \
    http://localhost:8083/connectors
