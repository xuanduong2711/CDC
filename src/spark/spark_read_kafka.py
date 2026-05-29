"""Spark CDC Processor - reads Kafka Debezium events, writes to MongoDB."""
import json
import logging
import os
import threading
import time
from multiprocessing import cpu_count
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, get_json_object
from pyspark.sql.types import StructType

from config.kafka_config import KafkaConfigManager
from config.spark_config import SparkConnect, get_spark_config

logger = logging.getLogger(__name__)

DATA_DIR = "data"
DLQ_DIR = os.path.join(DATA_DIR, "dlq")
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(DLQ_DIR, exist_ok=True)

MAX_RETRIES = 3
RETRY_DELAY = 1
DEFAULT_CHECKPOINT_LOCATION = "data/checkpoints/spark_cdc"
DEFAULT_STARTING_OFFSETS = "earliest"


def _load_mysql_schemas(topics: List[str]) -> Dict[str, StructType]:
    """Load MySQL table schemas dynamically via get_table_schema()."""
    from src.kafka.kafka_create_topic import get_table_schema

    schemas: Dict[str, StructType] = {}
    for topic in topics:
        table_name = topic.split(".")[-1]
        if table_name in schemas:
            continue
        try:
            schema = get_table_schema(table_name)
            schemas[table_name] = schema
            logger.info("Loaded dynamic schema for %s: %d fields", table_name, len(schema))
        except Exception:
            logger.warning("Could not load schema for %s; topic will be skipped", table_name)
    return schemas


def _table_name_from_topic(topic: str) -> str:
    return topic.rsplit(".", 1)[-1]


def _row_to_dict(value: Any) -> Optional[dict]:
    if value is None:
        return None
    if hasattr(value, "asDict"):
        return value.asDict(recursive=True)
    if isinstance(value, dict):
        return dict(value)
    logger.warning("Unsupported parsed CDC payload type: %s", type(value).__name__)
    return None


def _get_query_key(data: dict) -> dict:
    if not data:
        return {}
    for key in ("id", "pk", "key"):
        if key in data and data[key] is not None:
            return {key: data[key]}
    for name in data:
        if name.endswith("_id") and data[name] is not None:
            return {name: data[name]}
    for name, val in data.items():
        if val is not None:
            return {name: val}
    return {next(iter(data)): data[next(iter(data))]}


def _write_to_dlq(record: dict, error: str, epoch_id: int):
    dlq_file = os.path.join(DLQ_DIR, f"dlq_{epoch_id}.jsonl")
    try:
        with open(dlq_file, "a") as f:
            f.write(json.dumps({"record": record, "error": error, "timestamp": time.time()}) + "\n")
    except Exception as e:
        logger.error("Failed to write to DLQ: %s", e)


def _bulk_write_with_retry(collection, operations: list, ordered: bool = False) -> Dict:
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            result = collection.bulk_write(operations, ordered=ordered)
            return {
                "success": True,
                "inserted": result.inserted_count,
                "modified": result.modified_count,
                "deleted": result.deleted_count,
                "upserted": len(result.upserted_ids) if hasattr(result, "upserted_ids") else 0,
            }
        except Exception as e:
            last_error = e
            if attempt < MAX_RETRIES - 1:
                logger.warning("Bulk write attempt %s failed: %s, retrying...", attempt + 1, e)
                time.sleep(RETRY_DELAY * (attempt + 1))
    return {"success": False, "error": str(last_error), "count": len(operations)}


def _resolve_checkpoint_location() -> str:
    return (
        os.getenv("CHECKPOINT_LOCATION")
        or os.getenv("KAFKA_CHECKPOINT_LOCATION")
        or DEFAULT_CHECKPOINT_LOCATION
    )


def _resolve_starting_offsets() -> str:
    value = os.getenv("KAFKA_STARTING_OFFSETS", DEFAULT_STARTING_OFFSETS).strip()
    return value or DEFAULT_STARTING_OFFSETS


class SparkCDCProcessor:
    def __init__(
        self,
        mongodb_config: dict,
        kafka_bootstrap: str,
        topics: List[str],
        checkpoint_location: str,
        enable_dlq: bool = True,
        starting_offsets: Optional[str] = None,
    ):
        self.mongodb_config = mongodb_config
        self.kafka_bootstrap = kafka_bootstrap
        self.topics = topics
        self.checkpoint_location = checkpoint_location
        self.enable_dlq = enable_dlq
        self.starting_offsets = starting_offsets or _resolve_starting_offsets()
        self.query = None
        self.thread = None
        self.stats = {"inserted": 0, "updated": 0, "deleted": 0, "skipped": 0, "errors": 0}
        self.last_batch_time = time.time()
        self.thread_error: Optional[BaseException] = None

        # Load dynamic MySQL schemas via get_table_schema()
        self.table_schemas = _load_mysql_schemas(topics)
        self.topic_schemas = self._build_topic_schema_map()
        self._init_spark()

    def _build_topic_schema_map(self) -> Dict[str, StructType]:
        topic_schemas = {}
        for topic in self.topics:
            table_name = _table_name_from_topic(topic)
            schema = self.table_schemas.get(table_name)
            if schema:
                topic_schemas[topic] = schema
            else:
                logger.warning("No Spark schema loaded for topic %s", topic)
        return topic_schemas

    def _init_spark(self):
        cfg = get_spark_config()
        jars = [j for j in cfg.get("jars", []) if "kafka" in j or "mongo" in j]

        num_cores = cpu_count()
        shuffle = os.getenv("SPARK_SHUFFLE_PARTITIONS", str(max(4, num_cores * 2)))
        default_parallelism = os.getenv("SPARK_DEFAULT_PARALLELISM", str(max(8, num_cores * 4)))

        kafka_max_rate = os.getenv("KAFKA_MAX_RATE_PER_PARTITION", "5000")
        kafka_fetch_min = os.getenv("KAFKA_FETCH_MIN_BYTES", "1024")
        kafka_fetch_max_wait = os.getenv("KAFKA_FETCH_MAX_WAIT_MS", "500")

        executor_memory = os.getenv("SPARK_EXECUTOR_MEMORY", "2g")
        driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "1g")

        conf = {
            "spark.executor.memory": executor_memory,
            "spark.executor.cores": os.getenv("SPARK_EXECUTOR_CORES", "2"),
            "spark.driver.memory": driver_memory,
            "spark.sql.shuffle.partitions": shuffle,
            "spark.default.parallelism": default_parallelism,
            "spark.streaming.backpressure.enabled": "true",
            "spark.streaming.kafka.maxRatePerPartition": kafka_max_rate,
            "spark.streaming.kafka.minPartitions": str(max(2, num_cores)),
            "spark.kafka.bootstrap.servers": self.kafka_bootstrap,
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.statistics.histogram.enabled": "true",
            "spark.memory.fraction": "0.6",
            "spark.memory.storageFraction": "0.5",
            "spark.network.timeout": "600s",
            "spark.executor.heartbeatInterval": "60s",
            "spark.mongodb.write.connection.uri": self.mongodb_config.get("uri"),
            "spark.mongodb.write.maxBatchSize": os.getenv("MONGO_MAX_BATCH_SIZE", "5000"),
            "spark.eventLog.enabled": "true",
            "spark.eventLog.dir": "data/spark-events",
        }

        self.spark_connect = SparkConnect(
            app_name=os.getenv("SPARK_APP_NAME", "CDC_Spark"),
            spark_conf=conf,
            jar_packages=jars,
            log_level="ERROR",
        )
        self.spark = self.spark_connect.spark

    def _build_stream_df(self):
        """
        Build streaming DataFrame from Kafka topics.
        Extracts raw JSON strings — parsing happens in _write_batch via from_json.
        """
        df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap) \
            .option("subscribe", ",".join(self.topics)) \
            .option("startingOffsets", self.starting_offsets) \
            .option("kafka.fetch.min.bytes", os.getenv("KAFKA_FETCH_MIN_BYTES", "1024")) \
            .option("kafka.fetch.max.wait.ms", os.getenv("KAFKA_FETCH_MAX_WAIT_MS", "500")) \
            .option("failOnDataLoss", "false") \
            .load()

        return df \
            .selectExpr("CAST(value AS STRING) as raw_json", "topic", "timestamp") \
            .withColumn("after_json", get_json_object(col("raw_json"), "$.payload.after")) \
            .withColumn("before_json", get_json_object(col("raw_json"), "$.payload.before")) \
            .withColumn("op", get_json_object(col("raw_json"), "$.payload.op")) \
            .filter(
                (col("after_json").isNotNull() | col("before_json").isNotNull())
                & col("op").isNotNull()
            ) \
            .select("after_json", "before_json", "op", "topic", "timestamp")

    def _write_batch(self, batch_df, batch_id: int) -> None:
        """
        Micro-batch callback:
        1. Parse after/before JSON into each topic's dynamic StructType
        2. foreachPartition writes to MongoDB
        """
        if not self.topic_schemas:
            raise RuntimeError(f"No dynamic MySQL schemas loaded for batch {batch_id}")

        parsed_any_topic = False
        topic_counts = batch_df.groupBy("topic").count().collect()
        batch_topics = [row.topic for row in topic_counts]

        if not batch_topics:
            logger.info("Batch %d has no CDC rows", batch_id)
            return

        logger.info(
            "Batch %d received topics: %s",
            batch_id,
            {row.topic: row["count"] for row in topic_counts},
        )

        missing_topics = [topic for topic in batch_topics if topic not in self.topic_schemas]
        if missing_topics:
            raise RuntimeError(
                f"Missing dynamic MySQL schemas for batch {batch_id}: {missing_topics}"
            )

        for topic in batch_topics:
            schema = self.topic_schemas[topic]
            topic_batch = batch_df.filter(col("topic") == topic)
            parsed = self._parse_topic_batch(topic_batch, schema)
            parsed.foreachPartition(lambda rows: self._process_partition(rows, batch_id))
            parsed_any_topic = True

        if batch_topics and not parsed_any_topic:
            raise RuntimeError(f"No topic schemas matched batch {batch_id}")

    def _parse_topic_batch(self, batch_df: DataFrame, schema: StructType) -> DataFrame:
        return batch_df \
            .withColumn("after", from_json(col("after_json"), schema)) \
            .withColumn("before", from_json(col("before_json"), schema))

    def _process_partition(self, rows, batch_id: int) -> None:
        """Process partition rows with after/before parsed as Spark Rows."""
        uri = self.mongodb_config.get("uri")
        db_name = self.mongodb_config.get("database")

        if not uri or not db_name:
            raise ValueError(
                "MongoDB config missing - "
                f"uri set: {bool(uri)}, database set: {bool(db_name)}"
            )

        from databases.mongodb_connect import MongoDBConnect
        from pymongo import DeleteOne, InsertOne, UpdateOne

        mongo = MongoDBConnect(
            uri=uri,
            database=db_name,
            max_pool_size=int(self.mongodb_config.get("max_pool_size", 100)),
            min_pool_size=int(self.mongodb_config.get("min_pool_size", 0)),
            server_selection_timeout_ms=int(
                self.mongodb_config.get("server_selection_timeout_ms", 5000)
            ),
        )
        try:
            _, db = mongo.connect()
            ops_map = {}
            local_stats = {
                "inserted": 0, "updated": 0, "deleted": 0, "skipped": 0, "errors": 0,
            }

            for row in rows:
                record = {
                    "after": row.after_json,
                    "before": row.before_json,
                    "op": row.op,
                    "topic": row.topic,
                }

                try:
                    after = _row_to_dict(row.after)
                    before = _row_to_dict(row.before)
                    op = row.op
                    topic = row.topic
                    ts = str(row.timestamp)

                    if op not in ("c", "r", "u", "d"):
                        logger.warning("Invalid op '%s' for topic '%s'", op, topic)
                        local_stats["skipped"] += 1
                        continue

                    coll = _table_name_from_topic(topic)
                    ops = ops_map.setdefault(coll, [])

                    if op in ("c", "r") and after:
                        doc = {**after, "ts": ts}
                        key = _get_query_key(after)
                        if key:
                            ops.append(UpdateOne(key, {"$set": doc}, upsert=True))
                        else:
                            ops.append(InsertOne(doc))
                        local_stats["inserted"] += 1
                    elif op == "u" and before and after:
                        key = _get_query_key(before)
                        if key:
                            ops.append(UpdateOne(key, {"$set": {**after, "ts": ts}}))
                            local_stats["updated"] += 1
                        else:
                            logger.warning("Cannot get query key for update")
                            local_stats["skipped"] += 1
                    elif op == "d" and before:
                        key = _get_query_key(before)
                        if key:
                            ops.append(DeleteOne(key))
                            local_stats["deleted"] += 1
                        else:
                            logger.warning("Cannot get query key for delete")
                            local_stats["skipped"] += 1
                    else:
                        local_stats["skipped"] += 1

                except Exception as e:
                    logger.error("Error processing record: %s", e)
                    local_stats["errors"] += 1
                    if self.enable_dlq:
                        _write_to_dlq(record, str(e), batch_id)

            for coll, ops in ops_map.items():
                if ops:
                    result = _bulk_write_with_retry(db[coll], ops, ordered=True)
                    if result["success"]:
                        logger.info(
                            "Collection '%s' batch %d: inserted=%s, "
                            "modified=%s, deleted=%s, upserted=%s",
                            coll,
                            batch_id,
                            result["inserted"],
                            result["modified"],
                            result["deleted"],
                            result["upserted"],
                        )
                    else:
                        logger.error("Failed to write to '%s': %s", coll, result["error"])
                        local_stats["errors"] += result["count"]
                        if self.enable_dlq:
                            _write_to_dlq({"collection": coll}, result["error"], batch_id)
                        raise RuntimeError(
                            f"MongoDB bulk write failed for collection '{coll}': {result['error']}"
                        )

            for key, val in local_stats.items():
                self.stats[key] += val

            logger.info("Batch %d partition stats: %s", batch_id, local_stats)

        except Exception as e:
            logger.error("Batch %d processing error: %s", batch_id, e)
            if self.enable_dlq:
                _write_to_dlq({"error": "batch_error"}, str(e), batch_id)
            raise
        finally:
            mongo.close()

    def _run(self) -> None:
        try:
            df = self._build_stream_df()
            trigger_ms = int(os.getenv("SPARK_TRIGGER_MS", "500"))

            self.query = df.writeStream \
                .foreachBatch(self._write_batch) \
                .option("checkpointLocation", self.checkpoint_location) \
                .option("failOnDataLoss", "false") \
                .trigger(processingTime=f"{trigger_ms} milliseconds") \
                .start()
            logger.info(
                "Stream started: topics=%s, checkpoint=%s, startingOffsets=%s, DLQ=%s, trigger=%sms",
                self.topics,
                self.checkpoint_location,
                self.starting_offsets,
                self.enable_dlq,
                trigger_ms,
            )
            self.query.awaitTermination()
        except BaseException as exc:
            self.thread_error = exc
            logger.error("Spark stream thread failed: %s", exc, exc_info=True)
            raise

    def start(self) -> "SparkCDCProcessor":
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        time.sleep(1)
        if self.thread_error:
            raise RuntimeError("Spark stream failed during startup") from self.thread_error
        return self

    def stop(self) -> None:
        if self.query:
            self.query.stop()
        if self.spark_connect:
            self.spark_connect.stop()
        logger.info("Final stats: %s", json.dumps(self.stats))


def _parse_topics(env_topics: Optional[str], kafka_info: Dict) -> List[str]:
    if env_topics:
        return [t.strip() for t in env_topics.split(",") if t.strip()]
    return kafka_info.get("topics", [])


def spark_run_cdc(
    mongodb_config: Optional[Dict] = None,
    kafka_bootstrap: Optional[str] = None,
    topics: Optional[List[str]] = None,
    enable_dlq: bool = True,
) -> SparkCDCProcessor:
    kafka_mgr = KafkaConfigManager()
    cfg = get_spark_config()
    kafka_info = kafka_mgr.get_kafka_topics()

    kafka_bootstrap = (
        kafka_bootstrap
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or kafka_info.get("kafka_broker")
    )

    env_topics = os.getenv("KAFKA_TOPICS")
    topics = topics or _parse_topics(env_topics, kafka_info)

    checkpoint = _resolve_checkpoint_location()

    mongodb_config = mongodb_config or {
        "uri": os.getenv("MONGO_URI")
        or os.getenv("MONGODB_URI")
        or cfg.get("mongodb", {}).get("uri"),
        "database": os.getenv("MONGO_DATABASE")
        or os.getenv("MONGODB_DATABASE")
        or cfg.get("mongodb", {}).get("database"),
        "max_pool_size": int(
            os.getenv("MONGO_MAX_POOL_SIZE", cfg.get("mongodb", {}).get("max_pool_size", 100))
        ),
        "min_pool_size": int(
            os.getenv("MONGO_MIN_POOL_SIZE", cfg.get("mongodb", {}).get("min_pool_size", 0))
        ),
        "server_selection_timeout_ms": int(
            os.getenv(
                "MONGO_SERVER_SELECTION_TIMEOUT_MS",
                cfg.get("mongodb", {}).get("server_selection_timeout_ms", 5000),
            )
        ),
    }

    starting_offsets = _resolve_starting_offsets()

    logger.info(
        "Starting CDC: topics=%s, bootstrap=%s, checkpoint=%s, startingOffsets=%s, DLQ=%s",
        topics,
        kafka_bootstrap,
        checkpoint,
        starting_offsets,
        enable_dlq,
    )

    return SparkCDCProcessor(
        mongodb_config,
        kafka_bootstrap,
        topics,
        checkpoint,
        enable_dlq,
        starting_offsets=starting_offsets,
    ).start()


if __name__ == "__main__":
    processor = spark_run_cdc(enable_dlq=True)
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        processor.stop()
