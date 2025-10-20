
# kafka-ingestion-server

High-throughput Go API that accepts JSON events and reliably pushes to Kafka with S3 failover.

## Key features
- High concurrency: goroutines + buffered channels + worker pool
- Batching and flush interval for efficient Kafka writes
- Confluent Kafka producer (librdkafka required)
- S3 failover: writes hour-organized NDJSON files on producer failure
- Graceful shutdown and simple metrics

## Environment variables / config
- KAFKA_BROKERS (comma separated)
- KAFKA_TOPIC
- S3_BUCKET
- AWS_REGION (for aws sdk config)
- WORKER_COUNT (default 16)
- BATCH_SIZE (default 500)
- FLUSH_INTERVAL_MS (default 200)
- MAX_INFLIGHT (default 10000)

## Build
```bash
go mod tidy
go build -o kafka-ingestion-server ./cmd
