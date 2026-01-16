# MongoDB CDC to OpenSearch via Redpanda

A production-ready Change Data Capture (CDC) pipeline system that streams MongoDB database changes to OpenSearch through Redpanda/Kafka, with comprehensive error handling and dead letter queue (DLQ) patterns.

## Architecture

```
┌──────────┐         ┌─────────────────┐         ┌────────────┐
│ MongoDB  │────────>│   Pipeline 1    │────────>│  Redpanda  │
│          │  CDC    │ mongodb-to-     │ Events  │   Topic    │
│ Replica  │ Stream  │ redpanda.yaml   │         │            │
│   Set    │         └─────────────────┘         └─────┬──────┘
└──────────┘                 │                          │
                             │ Invalid                  │ Valid
                             │ Events                   │ Events
                             ▼                          ▼
                    ┌─────────────────┐       ┌─────────────────┐
                    │  Redpanda DLQ   │       │   Pipeline 2    │
                    │     Topic       │       │ redpanda-to-    │
                    └─────────────────┘       │ opensearch.yaml │
                                              └────────┬────────┘
                                                       │
                                    ┌──────────────────┼──────────────────┐
                                    │                  │                  │
                                    ▼                  ▼                  ▼
                            ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
                            │ OpenSearch   │  │ Processing   │  │ OpenSearch   │
                            │   Index      │  │     DLQ      │  │  Write DLQ   │
                            └──────────────┘  └──────────────┘  └──────────────┘
```

## Features

### Pipeline 1: MongoDB CDC to Redpanda
- Streams MongoDB change events using logical replication
- Initial snapshot support with parallel processing
- CDC event validation and error detection
- Checkpoint-based resume capability (survives restarts)
- Automatic partitioning by MongoDB document `_id`
- Dead letter queue for malformed CDC events

### Pipeline 2: Redpanda to OpenSearch
- Multi-stage error handling with three DLQ topics
- JSON parsing and validation with detailed error tracking
- Automatic document transformation for OpenSearch
- Support for insert, update, and delete operations
- Fallback output on OpenSearch write failures
- Batched writes for optimal performance
- Error count tracking and monitoring

### Error Handling
- **CDC Validation Errors** → `{topic}_dlq`
- **Processing Errors** (parse/validate/transform) → `{topic}_processing_dlq`
- **OpenSearch Write Errors** → `{topic}_opensearch_dlq`

## Prerequisites

### Required Software
- **Redpanda Connect (rpk)** - [Installation Guide](https://docs.redpanda.com/redpanda-connect/get-started/)
- **MongoDB 4.0+** - Must be running as a replica set
- **Redpanda or Kafka** - Kafka-compatible message broker
- **OpenSearch 1.x/2.x** or Elasticsearch 7.x/8.x

### System Requirements
- Network access between all components
- Sufficient disk space for checkpoints and DLQ messages
- CPU cores for snapshot parallelism (default: 4)

## Quick Start

### 1. Configure Environment Variables

```bash
# Copy example file
cp .env.example .env

# Edit with your credentials
nano .env
```

Required variables:
```bash
# MongoDB
MONGODB_URL=mongodb://host1:27017,host2:27017,host3:27017
MONGODB_USERNAME=cdc_user
MONGODB_PASSWORD=your_secure_password
MONGODB_DATABASE=your_database
MONGODB_COLLECTIONS=collection1,collection2

# Redpanda/Kafka
REDPANDA_BROKERS=broker1:9092,broker2:9092,broker3:9092
REDPANDA_CDC_TOPIC=mongodb_cdc_events
REDPANDA_USERNAME=your_username
REDPANDA_PASSWORD=your_password

# OpenSearch
OPENSEARCH_URL=https://opensearch-host:9200
OPENSEARCH_INDEX=mongodb_changes
OPENSEARCH_USERNAME=admin
OPENSEARCH_PASSWORD=your_password
```

### 2. Create Required Topics

```bash
# Main CDC events topic
rpk topic create mongodb_cdc_events -p 3 -r 3

# DLQ topics
rpk topic create mongodb_cdc_events_dlq -p 3 -r 3
rpk topic create mongodb_cdc_events_processing_dlq -p 3 -r 3
rpk topic create mongodb_cdc_events_opensearch_dlq -p 3 -r 3
```

### 3. Validate Configurations

```bash
# Validate Pipeline 1
rpk connect lint --env-file .env mongodb-to-redpanda.yaml

# Validate Pipeline 2
rpk connect lint --env-file .env redpanda-to-opensearch.yaml
```

### 4. Launch Pipelines

Run in separate terminals:

```bash
# Terminal 1: MongoDB → Redpanda
rpk connect run --env-file .env mongodb-to-redpanda.yaml

# Terminal 2: Redpanda → OpenSearch
rpk connect run --env-file .env redpanda-to-opensearch.yaml
```

## MongoDB Configuration

### Replica Set Requirement

**MongoDB CDC requires a replica set** - standalone instances do not support change streams.

#### Convert Standalone to Replica Set

```bash
# 1. Stop MongoDB
sudo systemctl stop mongod

# 2. Edit /etc/mongod.conf
replication:
  replSetName: "rs0"

# 3. Start MongoDB
sudo systemctl start mongod

# 4. Initiate replica set
mongosh --eval "rs.initiate()"
```

#### Verify Replica Set Status

```bash
mongosh --eval "rs.status()"
```

### User Permissions

The MongoDB user needs specific permissions for CDC:

```javascript
// Create dedicated CDC user
use admin
db.createUser({
  user: "cdc_user",
  pwd: "secure_password",
  roles: [
    { role: "read", db: "your_database" },
    { role: "changeStream", db: "your_database" }
  ]
})
```

### Change Stream Considerations

1. **Oplog Size**: Change streams read from the oplog. Ensure sufficient oplog size for your workload
   ```javascript
   // Check current oplog size (MB)
   use local
   db.oplog.rs.stats().maxSize / (1024 * 1024)

   // Resize oplog if needed (requires MongoDB 4.0+)
   use admin
   db.adminCommand({replSetResizeOplog: 1, size: 10240})  // 10GB
   ```

2. **Resume Tokens**: The pipeline stores resume tokens in checkpoints. If the oplog doesn't contain the checkpoint timestamp, you'll need to restart from a new snapshot.

3. **Initial Snapshot**: Set `stream_snapshot: true` to capture existing data before streaming changes. This creates an initial load of all documents.

4. **Connection String Format**:
   ```bash
   # Replica set format (required)
   mongodb://host1:27017,host2:27017,host3:27017/?replicaSet=rs0

   # Include auth database
   mongodb://user:pass@host1:27017,host2:27017/?replicaSet=rs0&authSource=admin
   ```

### Performance Tuning

- `read_batch_size: 1000` - Increase for high-throughput workloads
- `snapshot_parallelism: 4` - Set based on CPU cores and MongoDB load
- `checkpoint_interval: 10s` - Balance durability vs. performance

## OpenSearch Configuration

### Index Creation

Create the index before running Pipeline 2:

```bash
curl -X PUT "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}" \
  -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}" \
  -H "Content-Type: application/json" \
  -d '{
    "settings": {
      "number_of_shards": 3,
      "number_of_replicas": 2,
      "refresh_interval": "5s"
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

### Authentication

The pipeline supports:
- **Basic Auth** (username/password)
- **AWS OpenSearch Service** (IAM roles via `aws.*` config)

For AWS OpenSearch:
```yaml
opensearch:
  aws:
    enabled: true
    region: us-east-1
    credentials:
      from_ec2_role: true  # or use id/secret
```

### TLS/SSL Configuration

```bash
# Required environment variables
OPENSEARCH_TLS_ENABLED=true
OPENSEARCH_TLS_SKIP_VERIFY=false  # Set true for self-signed certs (not recommended)
```

For custom CA certificates:
```yaml
opensearch:
  tls:
    enabled: true
    root_cas_file: /path/to/ca.crt
```

### Document ID Mapping

The pipeline uses MongoDB's `_id` field as the OpenSearch document ID:
- Ensures idempotency (replaying events is safe)
- Update operations overwrite existing documents
- Delete operations remove documents by ID

### Operation Handling

| MongoDB Operation | OpenSearch Action | Behavior |
|-------------------|-------------------|----------|
| `insert` | `index` | Creates new document |
| `update` | `index` | Overwrites existing document |
| `delete` | `delete` | Removes document |
| `replace` | `index` | Overwrites entire document |

### Performance Tuning

```yaml
batching:
  count: 100          # Documents per batch
  period: "2s"        # Max wait time
  byte_size: 5242880  # 5MB batch size

max_in_flight: 10     # Parallel requests
```

Adjust based on:
- OpenSearch cluster size and shard count
- Network latency
- Document size
- Indexing rate limits

## Redpanda Cloud Configuration

### Connection Requirements

Redpanda Cloud uses **SASL/SCRAM authentication** and **TLS**:

```bash
# .env configuration
REDPANDA_BROKERS=seed-abc123.cloud.redpanda.com:9092
REDPANDA_SASL_MECHANISM=SCRAM-SHA-256
REDPANDA_USERNAME=your-cloud-username
REDPANDA_PASSWORD=your-cloud-password
```

### TLS Configuration

If using custom certificates or self-signed certs:

```yaml
# Add to both pipeline files under sasl section
tls:
  enabled: true
  skip_cert_verify: false  # Use true only for dev/testing
  root_cas_file: /path/to/redpanda-ca.crt
```

### Topic Configuration

Redpanda Cloud considerations:

1. **Partition Count**: Redpanda handles high partition counts better than Kafka
   ```bash
   # More partitions = better parallelism
   rpk topic create mongodb_cdc_events -p 6 -r 3
   ```

2. **Replication Factor**: Redpanda Cloud typically requires `rf=3`
   ```bash
   rpk topic create mongodb_cdc_events -r 3
   ```

3. **Retention Policy**:
   ```bash
   # Set retention (7 days example)
   rpk topic alter-config mongodb_cdc_events --set retention.ms=604800000

   # Or size-based retention (10GB)
   rpk topic alter-config mongodb_cdc_events --set retention.bytes=10737418240
   ```

### Schema Registry (Optional)

For production deployments with schema validation:

```yaml
# Add to pipeline outputs
schema_registry_encode:
  url: https://schema-registry.cloud.redpanda.com
  subject: mongodb_cdc_events-value
  basic_auth:
    enabled: true
    username: ${SCHEMA_REGISTRY_USER}
    password: ${SCHEMA_REGISTRY_PASSWORD}
```

### Consumer Groups

Pipeline 2 uses consumer groups for offset management:

```bash
# Monitor consumer lag
rpk group describe opensearch-consumer

# Reset offsets if needed (careful!)
rpk group seek opensearch-consumer --to start
```

### Rate Limiting

Redpanda Cloud may have rate limits:

```yaml
# Add to pipeline if you hit limits
rate_limit_resources:
  - label: cloud_limit
    local:
      count: 1000    # Requests per period
      interval: 1s   # Period

# Reference in output
output:
  redpanda:
    rate_limit: cloud_limit
```

### Network Configuration

Redpanda Cloud endpoints:
- **Public endpoints**: `*.cloud.redpanda.com:9092`
- **Private link**: Contact Redpanda for VPC peering setup

Firewall rules:
- Outbound TCP 9092 (Kafka protocol)
- Outbound TCP 443 (Schema Registry, Admin API)

### Monitoring

Redpanda Cloud console provides:
- Topic throughput and lag
- Consumer group offsets
- Partition distribution
- Error rates

Access at: https://cloud.redpanda.com

## Monitoring & Operations

### View Pipeline Logs

Logs include:
- **INFO**: Normal operations, checkpoints
- **WARN**: Validation issues
- **ERROR**: Processing failures (also sent to DLQ)

Enable debug logging:
```bash
rpk connect run --log.level DEBUG --env-file .env pipeline.yaml
```

### Monitor DLQ Topics

```bash
# Check DLQ message counts
rpk topic describe mongodb_cdc_events_dlq
rpk topic describe mongodb_cdc_events_processing_dlq
rpk topic describe mongodb_cdc_events_opensearch_dlq

# Consume and inspect errors
rpk topic consume mongodb_cdc_events_processing_dlq -f '%v\n'
```

### Check Consumer Lag

```bash
# Monitor offset lag
rpk group describe opensearch-consumer

# Output shows lag per partition
# High lag indicates processing can't keep up
```

### Verify Data Flow

```bash
# Count documents in OpenSearch
curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_count" \
  -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}"

# Search recent changes
curl -X GET "${OPENSEARCH_URL}/${OPENSEARCH_INDEX}/_search" \
  -u "${OPENSEARCH_USERNAME}:${OPENSEARCH_PASSWORD}" \
  -H "Content-Type: application/json" \
  -d '{
    "query": {"match_all": {}},
    "sort": [{"_cdc_timestamp": "desc"}],
    "size": 10
  }'
```

## Troubleshooting

### Pipeline 1 Issues

**MongoDB connection failures**
```
Error: connection refused / authentication failed
```
- Verify replica set is running: `mongosh --eval "rs.status()"`
- Check connection string format includes `replicaSet=rs0`
- Verify user has `changeStream` role
- Check network connectivity and firewall rules

**Checkpoint errors**
```
Error: failed to load checkpoint
```
- Checkpoint cache is in-memory and resets on restart
- For persistent checkpoints, replace `memory` cache with `redis` or `file`

**Missing CDC events**
```
Warning: oplog position not found
```
- Oplog doesn't contain checkpoint timestamp
- Increase oplog size or reduce checkpoint interval
- Restart pipeline with fresh snapshot

### Pipeline 2 Issues

**JSON parsing errors**
```
Error: invalid character 'x' looking for beginning of value
```
- Check message format in Redpanda topic
- Verify Pipeline 1 is producing valid JSON
- Check for encoding issues (UTF-8 required)

**OpenSearch authentication failures**
```
Error: 401 Unauthorized
```
- Verify `OPENSEARCH_USERNAME` and `OPENSEARCH_PASSWORD`
- Check user has `write` permission on index
- For AWS OpenSearch, verify IAM role permissions

**High processing DLQ rate**
```
Warning: many messages in processing_dlq
```
- Consume DLQ to inspect error types
- Common issues: missing required fields, type mismatches
- Adjust transformation logic in `transform_for_opensearch` processor

**OpenSearch write errors**
```
Error: 429 Too Many Requests
```
- Reduce batch size or increase `period`
- Lower `max_in_flight` value
- Scale up OpenSearch cluster
- Check OpenSearch indexing rate limits

### Common Patterns

**Replay from beginning**
```bash
# Stop pipelines
# Reset consumer group offsets
rpk group seek opensearch-consumer --to start
# Restart Pipeline 2
```

**Reprocess DLQ messages**
```bash
# Consume DLQ, fix data, produce back to main topic
rpk topic consume mongodb_cdc_events_processing_dlq | \
  jq -c '{...}' | \
  rpk topic produce mongodb_cdc_events
```

**Skip bad messages**
```bash
# Commit offsets past problematic messages
rpk group seek opensearch-consumer --to end
```

## Production Considerations

### High Availability

- Run multiple instances of each pipeline behind a load balancer
- Use Redpanda consumer groups for automatic failover
- Configure pipeline restarts via systemd or Kubernetes

### Scaling

- **Horizontal**: Add more pipeline instances (consumer group handles distribution)
- **Vertical**: Increase `snapshot_parallelism`, `max_in_flight`, batch sizes
- **Partitions**: Add more topic partitions for parallel processing

### Security

- Store `.env` file securely (e.g., AWS Secrets Manager, HashiCorp Vault)
- Use TLS for all connections
- Rotate credentials regularly
- Restrict network access with security groups/firewall rules
- Never commit `.env` to version control

### Backup & Recovery

- Back up MongoDB with `mongodump` before enabling CDC
- Store checkpoint data externally for stateless deployments
- Keep DLQ messages for auditing and reprocessing
- Test disaster recovery procedures regularly

## Performance Benchmarks

Expected throughput (varies by hardware):

| Component | Throughput | Latency |
|-----------|------------|---------|
| Pipeline 1 | 10K-50K events/sec | <100ms |
| Pipeline 2 | 5K-20K docs/sec | <500ms |
| End-to-end | Limited by slowest component | <1s |

Factors affecting performance:
- Document size
- Network latency
- OpenSearch cluster size
- Batch configurations
- Number of partitions

## License

MIT License - See LICENSE file for details

## Support

- **Redpanda Connect Docs**: https://docs.redpanda.com/redpanda-connect/
- **MongoDB CDC Guide**: https://www.mongodb.com/docs/manual/changeStreams/
- **OpenSearch Documentation**: https://opensearch.org/docs/
- **Issue Tracker**: [Create an issue](https://github.com/your-repo/issues)

## Additional Resources

- [TESTING.md](TESTING.md) - Detailed testing procedures
- [.env.example](.env.example) - Environment variable template
- MongoDB CDC input: https://github.com/redpanda-data/connect/blob/main/docs/modules/components/pages/inputs/mongodb_cdc.adoc
- OpenSearch output: https://github.com/redpanda-data/connect/blob/main/docs/modules/components/pages/outputs/opensearch.adoc
