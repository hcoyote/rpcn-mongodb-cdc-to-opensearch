# Testing MongoDB CDC to OpenSearch Pipelines

## Prerequisites

1. **Install Redpanda Connect (rpk)**
   ```bash
   # Follow installation instructions at:
   # https://docs.redpanda.com/redpanda-connect/get-started/
   ```

2. **Set up environment variables**
   ```bash
   cp .env.example .env
   # Edit .env with your actual credentials
   ```

3. **Add .env to .gitignore**
   ```bash
   echo ".env" >> .gitignore
   ```

## Pipeline 1: MongoDB CDC to Redpanda

### Setup

1. **Configure MongoDB for CDC**
   - Ensure MongoDB replica set is running
   - Enable change streams on your database

2. **Create Redpanda topics**
   ```bash
   rpk topic create mongodb_cdc_events -p 3 -r 3
   rpk topic create mongodb_cdc_events_dlq -p 3 -r 3
   ```

### Run Pipeline

```bash
rpk connect run --env-file .env mongodb-to-redpanda.yaml
```

### Test CDC Events

1. **Insert a document**
   ```bash
   mongosh "${MONGODB_URL}" --eval '
   db.getSiblingDB("your_database_name").your_collection1.insertOne({
     name: "John Doe",
     email: "john@example.com",
     created_at: new Date()
   })'
   ```

2. **Update a document**
   ```bash
   mongosh "${MONGODB_URL}" --eval '
   db.getSiblingDB("your_database_name").your_collection1.updateOne(
     {name: "John Doe"},
     {$set: {email: "john.doe@example.com"}}
   )'
   ```

3. **Delete a document**
   ```bash
   mongosh "${MONGODB_URL}" --eval '
   db.getSiblingDB("your_database_name").your_collection1.deleteOne({name: "John Doe"})'
   ```

### Verify Results

```bash
# Check main topic for CDC events
rpk topic consume mongodb_cdc_events --num 10

# Check DLQ topic for any errors
rpk topic consume mongodb_cdc_events_dlq --num 10
```

## Pipeline 2: Redpanda to OpenSearch

### Setup

1. **Create OpenSearch index**
   ```bash
   curl -X PUT "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}" \
     -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}" \
     -H "Content-Type: application/json" \
     -d '{
       "settings": {
         "number_of_shards": 3,
         "number_of_replicas": 2
       },
       "mappings": {
         "properties": {
           "_cdc_operation": {"type": "keyword"},
           "_cdc_timestamp": {"type": "date"},
           "_cdc_source": {"type": "keyword"},
           "_cdc_database": {"type": "keyword"}
         }
       }
     }'
   ```

2. **Create DLQ topics**
   ```bash
   rpk topic create mongodb_cdc_events_opensearch_dlq -p 3 -r 3
   rpk topic create mongodb_cdc_events_processing_dlq -p 3 -r 3
   ```

### Run Pipeline

```bash
rpk connect run --env-file .env redpanda-to-opensearch.yaml
```

### Verify OpenSearch Writes

1. **Check document count**
   ```bash
   curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_count" \
     -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}"
   ```

2. **Search for recent changes**
   ```bash
   curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_search" \
     -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}" \
     -H "Content-Type: application/json" \
     -d '{
       "query": {"match_all": {}},
       "sort": [{"_cdc_timestamp": "desc"}],
       "size": 10
     }'
   ```

3. **Check specific document**
   ```bash
   curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_doc/{document_id}" \
     -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}"
   ```

### Monitor Error Queues

```bash
# Check OpenSearch write failures
rpk topic consume mongodb_cdc_events_opensearch_dlq --num 10

# Check processing errors (parsing, validation, transformation)
rpk topic consume mongodb_cdc_events_processing_dlq --num 10
```

## End-to-End Test

1. **Start both pipelines** (in separate terminals)
   ```bash
   # Terminal 1
   rpk connect run --env-file .env mongodb-to-redpanda.yaml

   # Terminal 2
   rpk connect run --env-file .env redpanda-to-opensearch.yaml
   ```

2. **Perform MongoDB operations**
   ```bash
   mongosh "${MONGODB_URL}" --eval '
   db.getSiblingDB("your_database_name").your_collection1.insertMany([
     {name: "Alice", age: 30, city: "NYC"},
     {name: "Bob", age: 25, city: "LA"},
     {name: "Charlie", age: 35, city: "Chicago"}
   ])'
   ```

3. **Verify in OpenSearch** (wait 2-3 seconds for batching)
   ```bash
   curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_search?q=name:Alice" \
     -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}"
   ```

## Monitoring

### View Pipeline Logs

Both pipelines include detailed logging:
- **INFO**: Normal operations
- **WARN**: Validation warnings
- **ERROR**: Processing failures (also sent to DLQ)

### Check Pipeline Health

```bash
# Monitor Redpanda lag
rpk group describe opensearch-consumer

# Check OpenSearch cluster health
curl -X GET "${OPENSEARCH_URL}/_cluster/health" \
  -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}"
```

## Troubleshooting

### Pipeline 1 Issues

- **MongoDB connection failed**: Check `MONGODB_URL`, credentials, and network access
- **Checkpoint errors**: Verify cache configuration and permissions
- **High DLQ volume**: Review MongoDB CDC event structure

### Pipeline 2 Issues

- **JSON parse errors**: Check Redpanda topic message format
- **OpenSearch auth failed**: Verify credentials and TLS settings
- **Transformation errors**: Review MongoDB CDC event structure vs. expected format
- **High processing DLQ**: Check for missing required fields in CDC events

## Performance Tuning

### Pipeline 1
- Adjust `read_batch_size` (default: 1000) for throughput
- Modify `checkpoint_interval` (default: 10s) for durability vs. performance
- Tune `snapshot_parallelism` (default: 4) based on CPU cores

### Pipeline 2
- Adjust batching `count` (default: 100) and `period` (default: 2s)
- Modify `max_in_flight` (default: 10) for parallelism
- Tune OpenSearch `byte_size` (default: 5MB) for bulk indexing
