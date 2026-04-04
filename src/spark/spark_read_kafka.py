"""Spark CDC Processor - reads from Kafka and writes to MongoDB with error handling"""
import json
import logging
import os
import threading
import time
from multiprocessing import cpu_count
from typing import Dict, List, Optional, Tuple

from pyspark.sql.functions import col, get_json_object
from config.kafka_config import KafkaConfigManager
from config.spark_config import SparkConnect, get_spark_config

logger = logging.getLogger(__name__)

DATA_DIR = "data"
DLQ_DIR = os.path.join(DATA_DIR, "dlq")
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(DLQ_DIR, exist_ok=True)

MAX_RETRIES = 3
RETRY_DELAY = 1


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
    """Write failed record to dead-letter queue"""
    dlq_file = os.path.join(DLQ_DIR, f"dlq_{epoch_id}.jsonl")
    try:
        with open(dlq_file, "a") as f:
            f.write(json.dumps({"record": record, "error": error, "timestamp": time.time()}) + "\n")
    except Exception as e:
        logger.error(f"Failed to write to DLQ: {e}")


def _bulk_write_with_retry(collection, operations: list, ordered: bool = False) -> Dict:
    """Bulk write with retry logic - returns result dict"""
    last_error = None
    
    for attempt in range(MAX_RETRIES):
        try:
            result = collection.bulk_write(operations, ordered=ordered)
            return {
                "success": True,
                "inserted": result.inserted_count,
                "modified": result.modified_count,
                "deleted": result.deleted_count,
                "upserted": len(result.upserted_ids) if hasattr(result, 'upserted_ids') else 0
            }
        except Exception as e:
            last_error = e
            if attempt < MAX_RETRIES - 1:
                logger.warning(f"Bulk write attempt {attempt + 1} failed: {e}, retrying...")
                time.sleep(RETRY_DELAY * (attempt + 1))
    
    return {
        "success": False,
        "error": str(last_error),
        "count": len(operations)
    }


class SparkCDCProcessor:
    def __init__(
        self,
        mongodb_config: dict,
        kafka_bootstrap: str,
        topics: List[str],
        checkpoint_location: str,
        enable_dlq: bool = True
    ):
        self.mongodb_config = mongodb_config
        self.kafka_bootstrap = kafka_bootstrap
        self.topics = topics
        self.checkpoint_location = checkpoint_location
        self.enable_dlq = enable_dlq
        self.query = None
        self.thread = None
        self.stats = {"insert": 0, "update": 0, "delete": 0, "skipped": 0, "errors": 0, "dlq": 0}
        self.last_batch_time = time.time()
        self._init_spark()

    def _init_spark(self):
        cfg = get_spark_config()
        jars = [j for j in cfg.get("jars", []) if "kafka" in j or "mongo" in j]

        shuffle = os.getenv("SPARK_SHUFFLE_PARTITIONS", str(max(1, cpu_count())))
        conf = {
            "spark.sql.shuffle.partitions": shuffle,
            "spark.streaming.backpressure.enabled": "true",
            "spark.streaming.kafka.maxRatePerPartition": os.getenv("KAFKA_MAX_RATE_PER_PARTITION", "1000"),
            "spark.mongodb.write.connection.uri": self.mongodb_config.get("uri")
        }

        self.spark_connect = SparkConnect(
            app_name=os.getenv("SPARK_APP_NAME", "CDC_Spark"),
            spark_conf=conf,
            jar_packages=jars,
            log_level="ERROR"
        )
        self.spark = self.spark_connect.spark

    def _build_stream_df(self):
        df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap) \
            .option("subscribe", ",".join(self.topics)) \
            .option("startingOffsets", "latest") \
            .load()

        return df \
            .selectExpr("CAST(value AS STRING) as json", "topic", "timestamp") \
            .withColumn("after", get_json_object(col("json"), "$.payload.after")) \
            .withColumn("before", get_json_object(col("json"), "$.payload.before")) \
            .withColumn("op", get_json_object(col("json"), "$.payload.op")) \
            .filter(col("after").isNotNull() | col("before").isNotNull()) \
            .select("after", "before", "op", "topic", "timestamp")

    def _write_batch(self, df, epoch_id: int):
        uri = self.mongodb_config.get("uri")
        db_name = self.mongodb_config.get("database")
        
        if not uri or not db_name:
            logger.error("MongoDB config missing - uri: %s, db: %s", uri, db_name)
            raise ValueError("MongoDB config missing")

        batch_stats = {"inserted": 0, "updated": 0, "deleted": 0, "skipped": 0, "errors": 0, "dlq": 0}

        def process_partition(rows):
            from pymongo import MongoClient, InsertOne, UpdateOne, DeleteOne
            import json as json_lib
            
            client = None
            try:
                client = MongoClient(uri, serverSelectionTimeoutMS=5000)
                db = client[db_name]
                ops_map = {}
                local_skipped = 0
                local_errors = 0

                for row in rows:
                    record = {"after": row.after, "before": row.before, "op": row.op, "topic": row.topic}
                    
                    try:
                        after = json_lib.loads(row.after) if row.after else None
                        before = json_lib.loads(row.before) if row.before else None
                        op = row.op
                        topic = row.topic
                        ts = str(row.timestamp)
                        
                        if op not in ("c", "u", "d"):
                            logger.warning(f"Invalid op '{op}' in batch {epoch_id}")
                            local_skipped += 1
                            continue
                        
                        coll = topic.split(".")[-1]
                        ops = ops_map.setdefault(coll, [])
                        
                        if op == "c" and after:
                            after["ts"] = ts
                            ops.append(("insert", InsertOne(after)))
                        elif op == "u" and before and after:
                            key = _get_query_key(before)
                            if key:
                                ops.append(("update", UpdateOne(key, {"$set": {**after, "ts": ts}})))
                            else:
                                logger.warning(f"Cannot get query key for update in batch {epoch_id}")
                                local_skipped += 1
                        elif op == "d" and before:
                            key = _get_query_key(before)
                            if key:
                                ops.append(("delete", DeleteOne(key)))
                            else:
                                logger.warning(f"Cannot get query key for delete in batch {epoch_id}")
                                local_skipped += 1
                        else:
                            local_skipped += 1
                            
                    except json_lib.JSONDecodeError as e:
                        logger.error(f"JSON parse error in batch {epoch_id}: {e}")
                        local_errors += 1
                        if self.enable_dlq:
                            _write_to_dlq(record, f"JSON parse error: {e}", epoch_id)
                            batch_stats["dlq"] += 1
                    except Exception as e:
                        logger.error(f"Error processing record in batch {epoch_id}: {e}")
                        local_errors += 1
                        if self.enable_dlq:
                            _write_to_dlq(record, str(e), epoch_id)
                            batch_stats["dlq"] += 1

                for coll, ops in ops_map.items():
                    if ops:
                        mongo_ops = [op for _, op in ops]
                        result = _bulk_write_with_retry(db[coll], mongo_ops, ordered=False)
                        
                        if result["success"]:
                            batch_stats["inserted"] += result["inserted"]
                            batch_stats["updated"] += result["modified"]
                            batch_stats["deleted"] += result["deleted"]
                            logger.debug(f"Batch {epoch_id}: {coll} - inserted={result['inserted']}, modified={result['modified']}, deleted={result['deleted']}")
                        else:
                            logger.error(f"Failed to write to {coll}: {result['error']}")
                            local_errors += result["count"]
                            if self.enable_dlq:
                                _write_to_dlq({"collection": coll, "operation": "bulk_write"}, result["error"], epoch_id)
                                batch_stats["dlq"] += result["count"]
                
                batch_stats["skipped"] += local_skipped
                batch_stats["errors"] += local_errors
                
            except Exception as e:
                logger.error(f"Partition processing error in batch {epoch_id}: {e}")
                if self.enable_dlq:
                    _write_to_dlq({"batch": epoch_id}, f"Partition error: {e}", epoch_id)
                    batch_stats["dlq"] += 1
            finally:
                if client:
                    client.close()

        df.rdd.foreachPartition(process_partition)
        
        self.stats["insert"] += batch_stats["inserted"]
        self.stats["update"] += batch_stats["updated"]
        self.stats["delete"] += batch_stats["deleted"]
        self.stats["skipped"] += batch_stats["skipped"]
        self.stats["errors"] += batch_stats["errors"]
        self.stats["dlq"] += batch_stats["dlq"]
        
        latency = (time.time() - self.last_batch_time) * 1000
        self.last_batch_time = time.time()
        
        logger.info(f"[Batch {epoch_id}] Latency: {latency:.0f}ms | I:{batch_stats['inserted']} U:{batch_stats['updated']} D:{batch_stats['deleted']} | Skipped: {batch_stats['skipped']} | Errors: {batch_stats['errors']} | DLQ: {batch_stats['dlq']}")

    def _run(self):
        df = self._build_stream_df()
        self.query = df.writeStream \
            .foreachBatch(self._write_batch) \
            .option("checkpointLocation", self.checkpoint_location) \
            .trigger(processingTime="100 milliseconds") \
            .start()
        logger.info(f"Stream started: {self.topics}, DLQ enabled: {self.enable_dlq}")
        self.query.awaitTermination()

    def start(self):
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        time.sleep(1)
        return self

    def stop(self):
        if self.query:
            self.query.stop()
        if self.spark_connect:
            self.spark_connect.stop()
        logger.info(f"Final stats: {json.dumps(self.stats)}")


def spark_run_cdc(
    mongodb_config: dict = None,
    kafka_bootstrap: str = None,
    topics: list = None,
    enable_dlq: bool = True
) -> SparkCDCProcessor:
    """Start CDC streaming from Kafka to MongoDB"""
    kafka_mgr = KafkaConfigManager()
    cfg = get_spark_config()

    kafka_bootstrap = kafka_bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS") or kafka_mgr.get_kafka_topics().get("kafka_broker")
    
    env_topics = os.getenv("KAFKA_TOPICS")
    topics = topics or ([t.strip() for t in env_topics.split(",")] if env_topics else kafka_mgr.get_kafka_topics().get("topics", []))
    
    checkpoint = os.getenv("KAFKA_CHECKPOINT_LOCATION") or "data/checkpoints/spark_cdc"
    
    mongodb_config = mongodb_config or {
        "uri": os.getenv("MONGODB_URI") or cfg.get("mongodb", {}).get("uri"),
        "database": os.getenv("MONGODB_DATABASE") or cfg.get("mongodb", {}).get("database"),
    }
    
    logger.info(f"Starting CDC: topics={topics}, bootstrap={kafka_bootstrap}, DLQ={enable_dlq}")
    
    return SparkCDCProcessor(mongodb_config, kafka_bootstrap, topics, checkpoint, enable_dlq).start()


if __name__ == "__main__":
    processor = spark_run_cdc(enable_dlq=True)
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        processor.stop()
