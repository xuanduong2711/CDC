# CDC (Change Data Capture)

Real-time data pipeline: **MySQL → Debezium → Kafka → Spark Streaming → MongoDB**

## Architecture

```
MySQL → Debezium → Kafka → Spark Streaming → MongoDB
```

## Features

- Real-time CDC capture from MySQL using Debezium
- Kafka message streaming with Debezium CDC format
- Spark Structured Streaming for processing
- Bulk MongoDB operations for high throughput
- Support for multiple tables
- Dynamic schema detection from MySQL
- Centralized configuration via `.env`

## Project Structure

```
CDC/
├── config/              # Configuration files
│   ├── database_config.py
│   ├── kafka_config.py
│   └── spark_config.py
├── databases/           # Database connectors
│   ├── mysql_connect.py
│   └── mongodb_connect.py
├── src/
│   ├── kafka/           # Kafka producers/consumers
│   │   ├── debezium_cdc.py
│   │   └── kafka_create_topic.py
│   └── spark/           # Spark processing
│       ├── main.py
│       └── spark_read_kafka.py
├── data/                # Data files & checkpoints
├── docker-compose.yaml  # Docker services
└── .env                 # Environment variables
```

## Quick Start

### 1. Configure Environment

Edit `.env`:
```env
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=secret
MYSQL_DATABASE=cdc_db

MONGO_URI=mongodb://localhost:27017
MONGO_DATABASE=cdc_db

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
CHECKPOINT_LOCATION=data/checkpoints/kafka_to_spark
```

### 2. Start Services

```bash
docker-compose up -d
```

### 3. Run CDC Pipeline

```python
from src.spark.main import CDCServer

server = CDCServer()
server.start()
```

## Configuration

| Variable | Description | Default |
|----------|-------------|---------|
| `MYSQL_HOST` | MySQL host | localhost |
| `MYSQL_PORT` | MySQL port | 3306 |
| `MYSQL_USER` | MySQL user | root |
| `MYSQL_PASSWORD` | MySQL password | - |
| `MYSQL_DATABASE` | MySQL database | - |
| `MONGO_URI` | MongoDB connection URI | - |
| `MONGO_DATABASE` | MongoDB database | - |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker | localhost:9092 |
| `CHECKPOINT_LOCATION` | Spark checkpoint dir | data/checkpoints/kafka_to_spark |

## Key Components

### Kafka Debezium CDC
- Captures MySQL row-level changes
- Outputs to Kafka topics: `{prefix}.{database}.{table}`

### Spark Streaming
- Reads from Kafka topics
- Parses Debezium CDC format (`payload.after`, `payload.before`, `payload.op`)
- Supports operations: `c` (create), `u` (update), `d` (delete)
- Bulk writes to MongoDB collections

### Bulk Operations
- `InsertOne`, `UpdateOne`, `DeleteOne` for MongoDB
- Grouped by collection for efficient batching
- Ordered=false for parallel execution

## Performance

- Uses `json.loads()` directly (~0.8ms vs 50ms for Spark DataFrame parsing)
- Bulk MongoDB operations
- 100ms trigger interval
- Backpressure enabled

## UI URLs

Access the management interfaces for each service:

| Service | URL | Description |
|---------|-----|-------------|
| **Kafka UI** | http://localhost:8080 | Monitor Kafka brokers, topics, and messages |
| **MongoDB Compass** | mongodb://localhost:27017 | Visual MongoDB database client |
| **MySQL Workbench** | localhost:3306 | MySQL database management |
| **phpMyAdmin** | http://localhost:8081 | Web-based MySQL management |
| **Debezium Health** | http://localhost:8083 | Debezium REST API and connector status |
