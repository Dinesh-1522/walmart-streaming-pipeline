# Walmart Streaming Pipeline

This project simulates real-time Walmart point-of-sale transactions from many stores, sends them through Kafka, processes them with PySpark Structured Streaming, and stores raw, enriched, and aggregated data in Delta Lake.

## Architecture

```text
Fake Walmart POS stores
        |
        | Python producer creates transaction events
        v
Kafka topic: walmart_transactions
        |
        | PySpark reads the stream continuously
        v
Structured Streaming transformations
        |
        | raw, cleaned, enriched, aggregated
        v
Delta Lake tables
        |
        | SQL queries
        v
Business answers
```

## What Each Part Does

`producer/data_generator.py`

Creates one fake transaction at a time. This is where store, product, quantity, price, payment method, and event time are generated.

`producer/pos_producer.py`

Connects to Kafka and continuously sends generated transactions to the `walmart_transactions` topic.

`spark/schemas.py`

Defines the expected transaction shape. Spark uses this schema to parse JSON safely instead of guessing field types.

`spark/transformations.py`

Contains the business logic:

- parse Kafka JSON
- remove invalid records
- calculate `total_amount`
- derive date and hour fields
- aggregate revenue and units sold by store, product, and time window

`spark/streaming_job.py`

The main streaming application. It reads Kafka, applies transformations, and writes Delta tables.

`delta/queries.sql`

Example SQL questions you can ask after metrics are written.

`config/settings.py`

Central place for topic names, Kafka addresses, Delta paths, and checkpoint paths.

## Data Event

Each Kafka message value is a JSON transaction:

```json
{
  "transaction_id": "TXN-...",
  "store_id": "STORE_102",
  "store_city": "Dallas",
  "store_state": "TX",
  "product_id": "PROD_001",
  "product_name": "Organic Milk",
  "category": "Grocery",
  "quantity": 2,
  "unit_price": 4.99,
  "payment_method": "card",
  "event_time": "2026-05-16T12:00:00+00:00"
}
```

## Pipeline Layers

### 1. Raw Transactions

Raw data is the event as Spark received it from Kafka.

Stored at:

```text
data/delta/raw_transactions
```

This is useful for debugging and replaying what arrived.

### 2. Enriched Transactions

Enriched data adds fields that analysts care about:

```text
total_amount = quantity * unit_price
sales_date
sales_hour
is_large_order
```

Stored at:

```text
data/delta/enriched_transactions
```

### 3. Sales Metrics

Aggregated metrics answer business questions:

```text
units sold per product per store per minute
revenue per product per store per minute
transaction count per product per store per minute
```

Stored at:

```text
data/delta/sales_metrics
```

## Core Concepts

### Event

One thing that happened. In this project, one event equals one POS transaction.

### Producer

The producer creates events and writes them to Kafka.

### Kafka Topic

A named stream of events. This project uses:

```text
walmart_transactions
```

### Offset

Kafka's position number for a message. Spark uses offsets to know what it has already read.

### Structured Streaming

Spark treats incoming Kafka data like a table that never stops growing.

### Watermark

A rule for late data. This project uses a short 30-second demo watermark so local metrics appear quickly. In a real retail pipeline, this might be 5 to 15 minutes depending on store network delay.

### Checkpoint

Spark's memory. Checkpoints let Spark recover after a restart without forgetting progress.

### Delta Lake

A reliable table format on top of files. Delta gives the project transaction logs, schema handling, and safer streaming writes.

## Run The Project

Create a Python environment:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Start Kafka and Spark containers:

```bash
docker compose up -d
```

Start the producer from your machine:

```bash
python -m producer.pos_producer --events-per-second 3
```

Start the Spark streaming job inside the Spark container:

```bash
docker compose exec -e PYTHONPATH=/app spark spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 \
  /app/spark/streaming_job.py
```

If `spark-submit` is not on `PATH` inside the Spark container, use the full path:

```bash
docker compose exec -e PYTHONPATH=/app spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0 \
  /app/spark/streaming_job.py
```

Verify Delta table counts after publishing data:

```bash
docker compose exec -e PYTHONPATH=/app spark /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /app/spark/verify_delta.py
```

Stop everything:

```bash
docker compose down
```

## Learning Path

Study the project in this order:

1. Read `producer/data_generator.py` and understand one transaction event.
2. Read `producer/pos_producer.py` and see how events enter Kafka.
3. Read `spark/schemas.py` and understand the contract Spark expects.
4. Read `spark/transformations.py` and trace how raw data becomes metrics.
5. Read `spark/streaming_job.py` and understand how the full stream is wired.
6. Read `delta/queries.sql` and connect the metrics to business questions.

## Business Questions This Project Can Answer

- What products are selling the most right now?
- Which city is generating the most revenue?
- Which store has the highest transaction volume?
- What categories are trending?
- Which products are hot in Dallas right now?
