# Post-Deployment Verification Checklist

## Infrastructure

- [ ] PostgreSQL container is healthy
- [ ] Kafka Connect container is healthy
- [ ] Both tables exist in database
- [ ] Both tables owned by `debezium` user
- [ ] TOAST columns set to EXTERNAL storage for both tables

## Connectors

- [ ] Connector 1 (postgres-cdc-connector) status: RUNNING
- [ ] Connector 2 (postgres-cdc-connector-2) status: RUNNING
- [ ] Two replication slots exist and are active
- [ ] Two publications exist with correct tables

## Kafka Topics

- [ ] Topic `postgres_cdc.public.cdc_test_table` exists
- [ ] Topic `postgres_cdc_2.public.cdc_test_table_2` exists
- [ ] Both topics have `cleanup.policy=delete`
- [ ] Both topics have `retention.ms=604800000`
- [ ] Both topics have 6 partitions
- [ ] Both topics have replication factor of 3

## Message Format Testing

### Table 1 (Envelope Format)
- [ ] INSERT produces message with `before: null` and `after: {...}`
- [ ] UPDATE produces message with `before: {...}` and `after: {...}`
- [ ] DELETE produces message with `before: {...}` and `after: null`
- [ ] All messages include `op`, `ts_ms`, `source` fields

### Table 2 (Flattened Format)
- [ ] INSERT produces message with only row data (no envelope)
- [ ] UPDATE produces message with only row data (no envelope)
- [ ] DELETE produces tombstone (null value)
- [ ] No `before`, `after`, `op`, `ts_ms`, `source` fields in INSERT/UPDATE

## Independence Testing

- [ ] Pause connector 1 → connector 2 still works
- [ ] Resume connector 1 → both work
- [ ] Pause connector 2 → connector 1 still works
- [ ] Resume connector 2 → both work

## TOAST Testing

- [ ] INSERT with large JSON (>10KB) captured correctly
- [ ] UPDATE of non-TOAST column does not include TOAST data in WAL
- [ ] UPDATE of TOAST column includes new TOAST value
- [ ] Large text fields (>10KB) handled correctly

## Data Integrity

- [ ] Record count in Postgres matches message count in Kafka
- [ ] All inserted records appear in Kafka
- [ ] All updated records show changes in Kafka
- [ ] All deleted records produce tombstones (table 2) or delete messages (table 1)

## Verification Commands

```bash
# Check connector status
curl -s http://localhost:8083/connectors/postgres-cdc-connector/status | jq '.connector.state'
curl -s http://localhost:8083/connectors/postgres-cdc-connector-2/status | jq '.connector.state'

# Check replication slots
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT slot_name, active FROM pg_replication_slots;"

# Check publications
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT pubname, tablename FROM pg_publication_tables;"

# Check table row counts
docker-compose exec postgres psql -U postgres -d testdb -c "SELECT 'cdc_test_table' as table, COUNT(*) FROM cdc_test_table UNION ALL SELECT 'cdc_test_table_2', COUNT(*) FROM cdc_test_table_2;"
```
