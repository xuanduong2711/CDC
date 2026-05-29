# CDC (Change Data Capture) Pipeline

```mermaid
flowchart LR
    F[GitHub Archive] --> A[MySQL]
    A --> B[Debezium]
    B --> C[Kafka]
    C --> D[Spark Streaming]
    D --> E[MongoDB]
```

## Overview

Python framework capturing MySQL database changes via Debezium/Kafka, processing with Spark Structured Streaming, and sinking to MongoDB.

## Prerequisites

- Docker & Docker Compose
- Python 3.12+
- Java 11+

## Quick Start

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python run_cdc.py
```

## Project Structure

```
├── src/
│   ├── cdc_runner.py          # Main entry point
│   ├── kafka/                 # Kafka & Debezium components
│   │   ├── debezium_cdc.py    # CDC event consumer & validator
│   │   ├── kafka_create_topic.py  # Topic & connector management
│   │   ├── kafka_downstream.py    # Downstream processor
│   │   └── kafka_validate.py      # Message validation
│   ├── spark/                 # Spark processing components
│   │   ├── bootstrap_load.py      # One-time data load
│   │   ├── spark_read_kafka.py    # Spark Streaming consumer
│   │   ├── spark_transformation.py # Data transformation
│   │   ├── spark_write_mysql.py   # MySQL JDBC writer
│   │   └── stream_processor.py    # Continuous stream runner
│   └── sql/
│       └── schema.sql         # MySQL schema definitions
├── config/                    # Configuration modules
├── databases/                 # Database connection pools
├── data/                      # GitHub Archive data files
├── tests/                     # Unit tests
└── docker-compose.yaml        # Infrastructure services
```

## Components

### Bootstrap
Loads GitHub Archive data into MySQL, creates Kafka topics, and registers Debezium connector.
- `bootstrap_load.py` — orchestrates full bootstrap pipeline
- `spark_transformation.py` — parses & transforms GitHub events into 5 MySQL tables
- `kafka_create_topic.py` — creates topics with configurable partitions/retention

### Streaming
Continuous CDC stream from Kafka to MongoDB via Spark Structured Streaming.
- `stream_processor.py` — validates Java, waits for Kafka topics, starts stream
- `spark_read_kafka.py` — debezium consumer with micro-batch processing, DLQ, retry logic

### Validation
- `kafka_validate.py` — message structure, operation type, duplicate detection
- `debezium_cdc.py` — data validation against MySQL column types

## Docker Services

| Service | Image | Port |
|---|---|---|
| Kafka | confluentinc/cp-kafka:7.5.0 | 9092, 29092 |
| Debezium Connect | debezium/connect:2.5 | 8083 |
| MySQL | mysql:8.0 | 3306 |
| MongoDB | mongo:7.0 | 27017 |
| Kafka UI | provectuslabs/kafka-ui | 8080 |
| Mongo Express | mongo-express | 8081 |
| phpMyAdmin | phpmyadmin | 8082 |

## Data Source

GitHub Archive events from 2015-03-01 (~10K events):
PushEvent, IssuesEvent, IssueCommentEvent, CreateEvent, PullRequestEvent, WatchEvent, ForkEvent, DeleteEvent, GollumEvent, MemberEvent, PublicEvent, WatchEvent

## Configuration

Environment variables in `.env`:
- MySQL connection (host, port, credentials)
- MongoDB URI & database
- Kafka bootstrap servers & topic prefix
- Connection pool sizes & timeouts

## Testing

```bash
pytest tests/
```
