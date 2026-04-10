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
