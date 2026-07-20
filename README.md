# Real-time Streaming Pipeline — Kafka & Spark Structured Streaming

Real-time data pipeline ingesting event-driven transactions via Kafka,
processing with Spark Structured Streaming (windowed aggregations),
and serving results through PostgreSQL + Redis caching layer.

## Architecture
````mermaid
flowchart TD
    A[Faker producer] --> B[Kafka topic: transactions]
    B --> C[Spark Structured Streaming<br/>windowed aggregation + checkpoint]
    C --> D[(PostgreSQL<br/>revenue_by_window)]
    C --> E[(Redis<br/>cache layer)]
    D --> F[Dashboard / API]
    E --> F
````
## Tech stack
- Apache Kafka — message broker
- Apache Spark Structured Streaming — stream processing
- PostgreSQL — persistent storage (idempotent UPSERT)
- Redis — caching layer
- Docker Compose — local infrastructure

## Key design decisions
- **Exactly-once semantics**: Spark checkpointing + idempotent UPSERT
  (ON CONFLICT DO UPDATE) on Postgres sink
- **Fault tolerance**: checkpoint location tracks Kafka offsets,
  allowing job restart without data loss/duplication
- **Cache-aside pattern**: Redis reduces redundant Postgres reads
  for low-latency lookups

## How to run
[copy phần "Thứ tự chạy thử toàn bộ pipeline" mình đưa trước đó]