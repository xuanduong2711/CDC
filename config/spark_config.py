"""Spark session management and configuration"""
import os
from dataclasses import asdict
from multiprocessing import cpu_count
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from pyspark.sql import SparkSession

from config.database_config import get_database_config
from config.kafka_config import KafkaConfigManager

load_dotenv()

# Spark configuration constants
DEFAULT_APP_NAME = "CDC_Spark"
DEFAULT_MASTER_URL = "local[*]"
DEFAULT_EXECUTOR_MEMORY = "2g"
DEFAULT_DRIVER_MEMORY = "1g"
DEFAULT_EXECUTOR_CORES = 2
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_TIME_ZONE = "Asia/Ho_Chi_Minh"
DEFAULT_EVENT_LOG_DIR = "data/spark-events"
DEFAULT_CHECKPOINT_LOCATION = "data/checkpoints/kafka_to_spark"

# Spark performance tuning constants
MEMORY_FRACTION = 0.6
STORAGE_FRACTION = 0.5
NETWORK_TIMEOUT = "600s"
HEARTBEAT_INTERVAL = "60s"
KAFKA_MAX_PARTITION_BYTES = 134217728
MONGO_BATCH_SIZE_DEFAULT = 5000
KAFKA_MAX_RATE_DEFAULT = 5000
KAFKA_FETCH_MIN_BYTES = 1024
KAFKA_FETCH_MAX_WAIT_MS = 500

JAR_PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    "mysql:mysql-connector-java:8.0.33",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.5.0"
]


class SparkConnect:
    """Manages Spark session creation and configuration"""

    def __init__(
        self,
        app_name: str = DEFAULT_APP_NAME,
        master_url: str = DEFAULT_MASTER_URL,
        executor_memory: Optional[str] = None,
        executor_cores: Optional[int] = None,
        driver_memory: Optional[str] = None,
        num_executors: Optional[int] = None,
        jar_packages: Optional[List[str]] = None,
        spark_conf: Optional[Dict[str, str]] = None,
        log_level: str = DEFAULT_LOG_LEVEL
    ) -> None:
        self.app_name = app_name
        self.master_url = master_url
        self.spark = self._create_spark_session(
            executor_memory or DEFAULT_EXECUTOR_MEMORY,
            executor_cores or DEFAULT_EXECUTOR_CORES,
            driver_memory or DEFAULT_DRIVER_MEMORY,
            num_executors or 1,
            jar_packages,
            spark_conf,
            log_level
        )

    def _create_spark_session(
        self,
        executor_memory: str,
        executor_cores: int,
        driver_memory: str,
        num_executors: int,
        jar_packages: Optional[List[str]] = None,
        spark_conf: Optional[Dict[str, str]] = None,
        log_level: str = DEFAULT_LOG_LEVEL
    ) -> SparkSession:
        """Create and configure Spark session"""
        builder = SparkSession.builder.appName(self.app_name)

        executor_memory = os.getenv("SPARK_EXECUTOR_MEMORY", executor_memory)
        executor_cores = int(os.getenv("SPARK_EXECUTOR_CORES", executor_cores))
        driver_memory = os.getenv("SPARK_DRIVER_MEMORY", driver_memory)
        num_executors = int(os.getenv("SPARK_EXECUTOR_INSTANCES", num_executors))
        log_level = os.getenv("SPARK_LOG_LEVEL", log_level)

        if self.master_url:
            builder = builder.master(self.master_url)

        builder.config("spark.executor.memory", executor_memory)
        builder.config("spark.executor.cores", executor_cores)
        builder.config("spark.driver.memory", driver_memory)
        builder.config("spark.executor.instances", num_executors)

        if jar_packages:
            builder.config("spark.jars.packages", ",".join(jar_packages))

        if spark_conf:
            for key, value in spark_conf.items():
                builder.config(key, value)

        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(log_level)
        return spark

    def stop(self) -> None:
        """Stop the Spark session"""
        if self.spark:
            self.spark.stop()


def _build_spark_config(num_cores: int, kafka_info: Dict[str, Any], db_configs: Dict[str, Any]) -> Dict[str, str]:
    """Build Spark configuration dictionary based on system resources"""
    shuffle_partitions = os.getenv("SPARK_SHUFFLE_PARTITIONS", str(max(4, num_cores * 2)))
    default_parallelism = os.getenv("SPARK_DEFAULT_PARALLELISM", str(max(8, num_cores * 3)))

    kafka_max_rate = os.getenv("KAFKA_MAX_RATE_PER_PARTITION", str(KAFKA_MAX_RATE_DEFAULT))
    mongo_batch_size = os.getenv("MONGO_MAX_BATCH_SIZE", str(MONGO_BATCH_SIZE_DEFAULT))
    executor_memory = os.getenv("SPARK_EXECUTOR_MEMORY", DEFAULT_EXECUTOR_MEMORY)
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", DEFAULT_DRIVER_MEMORY)
    executor_cores = os.getenv("SPARK_EXECUTOR_CORES", str(DEFAULT_EXECUTOR_CORES))

    return {
        "spark.app.name": os.getenv("SPARK_APP_NAME", DEFAULT_APP_NAME),
        "spark.sql.session.timeZone": os.getenv("SPARK_TIME_ZONE", DEFAULT_TIME_ZONE),
        "spark.sql.shuffle.partitions": shuffle_partitions,
        "spark.default.parallelism": default_parallelism,
        "spark.sql.files.maxPartitionBytes": str(KAFKA_MAX_PARTITION_BYTES),
        "spark.executor.memory": executor_memory,
        "spark.executor.cores": executor_cores,
        "spark.driver.memory": driver_memory,
        "spark.memory.fraction": os.getenv("SPARK_MEMORY_FRACTION", str(MEMORY_FRACTION)),
        "spark.memory.storageFraction": os.getenv("SPARK_MEMORY_STORAGE_FRACTION", str(STORAGE_FRACTION)),
        "spark.streaming.backpressure.enabled": os.getenv("SPARK_BACKPRESSURE_ENABLED", "true"),
        "spark.streaming.kafka.maxRatePerPartition": kafka_max_rate,
        "spark.streaming.kafka.minPartitions": str(max(2, num_cores)),
        "spark.kafka.bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", kafka_info["kafka_broker"]),
        "spark.sql.adaptive.enabled": os.getenv("SPARK_SQL_AQE_ENABLED", "true"),
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": os.getenv("SPARK_SQL_SKEW_JOIN_ENABLED", "true"),
        "spark.sql.statistics.histogram.enabled": os.getenv("SPARK_SQL_HISTOGRAM_ENABLED", "true"),
        "spark.shuffle.compress": "true",
        "spark.io.compression.codec": "snappy",
        "spark.sql.autoBroadcastJoinThreshold": "104857600",
        "spark.network.timeout": NETWORK_TIMEOUT,
        "spark.executor.heartbeatInterval": HEARTBEAT_INTERVAL,
        "spark.mongodb.write.connection.uri": db_configs["mongodb"].uri,
        "spark.mongodb.write.maxBatchSize": mongo_batch_size,
        "spark.eventLog.enabled": os.getenv("SPARK_EVENT_LOG_ENABLED", "true"),
        "spark.eventLog.dir": os.getenv("SPARK_EVENT_LOG_DIR", DEFAULT_EVENT_LOG_DIR),
        "spark.jars.packages": ",".join(JAR_PACKAGES),
    }


def get_spark_config() -> Dict[str, Any]:
    """Retrieve database and Spark configuration using managers"""
    db_configs = get_database_config()
    kafka_mgr = KafkaConfigManager()
    kafka_info = kafka_mgr.get_kafka_topics()

    num_cores = cpu_count()
    spark_conf = _build_spark_config(num_cores, kafka_info, db_configs)

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", kafka_info["kafka_broker"])
    checkpoint_location = os.getenv("CHECKPOINT_LOCATION", DEFAULT_CHECKPOINT_LOCATION)

    return {
        "mysql": asdict(db_configs["mysql"]),
        "mongodb": asdict(db_configs["mongodb"]),
        "kafka": {
            "bootstrap_servers": kafka_bootstrap,
            "topics": kafka_info["topics"],
            "topic_prefix": kafka_info["topic_prefix"],
            "database_name": kafka_info["database_name"],
            "checkpoint_location": checkpoint_location
        },
        "spark_conf": spark_conf,
        "jars": JAR_PACKAGES
    }
