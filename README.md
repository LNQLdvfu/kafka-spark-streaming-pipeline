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
### 1. Setup environment variables

Copy file mẫu và điền giá trị thật:

```bash
cp .env.example .env
```

### 2. Khởi động hạ tầng (Kafka, PostgreSQL, Redis)

```bash
docker compose up -d
```

Kiểm tra cả 3 container đã chạy:

```bash
docker ps
```

### 3. Tạo Kafka topic

```bash
docker exec -it kafka kafka-topics --create \
  --topic transactions \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### 4. Tạo conda environment

```bash
conda env create -f environment.yml
conda activate streaming_env
```

### 5. Chạy producer (terminal 1)

```bash
python producer/faker_producer.py
```

### 6. Chạy Spark Structured Streaming job (terminal 2)

```bash
cd streaming
python spark_streaming_job.py
```

Lần chạy đầu sẽ mất 30s–2 phút để Spark tải Kafka/Postgres connector.

### 7. Kiểm tra dữ liệu đã ghi vào Postgres

```bash
docker exec -it streaming_postgres psql -U streaming_user -d streaming_db \
  -c "SELECT * FROM revenue_by_window ORDER BY window_start DESC LIMIT 10;"
```

### 8. Chạy dashboard (đọc Redis cache, fallback Postgres)

```bash
cd ..
python -m dashboard.app
```