"""Spark session management and configuration"""
from typing import Optional, List, Dict
from dataclasses import asdict
from pyspark.sql import SparkSession
from config.database_config import get_database_config
from config.kafka_config import KafkaConfigManager
import os
from dotenv import load_dotenv

load_dotenv()


class SparkConnect:
    """Manages Spark session creation and configuration"""

    def __init__(
        self,
        app_name: str = "SparkApp",
        master_url: str = "local[*]",
        executor_memory: Optional[str] = None,
        executor_cores: Optional[int] = None,
        driver_memory: Optional[str] = None,
        num_executors: Optional[int] = None,
        jar_packages: Optional[List[str]] = None,
        spark_conf: Optional[Dict[str, str]] = None,
        log_level: str = "INFO"
    ):
        self.app_name = app_name
        self.master_url = master_url
        self.spark = self.create_spark_session(
            executor_memory, executor_cores, driver_memory,
            num_executors, jar_packages, spark_conf, log_level
        )

    def create_spark_session(
        self,
        executor_memory: Optional[str] = "2g",
        executor_cores: Optional[int] = 2,
        driver_memory: Optional[str] = "2g",
        num_executors: Optional[int] = 1,
        jar_packages: Optional[List[str]] = None,
        spark_conf: Optional[Dict[str, str]] = None,
        log_level: str = "INFO"
    ) -> SparkSession:
        """Create and configure Spark session"""
        builder = SparkSession.builder.appName(self.app_name)

        if self.master_url:
            builder = builder.master(self.master_url)

        if executor_memory:
            builder.config("spark.executor.memory", executor_memory)
        if executor_cores:
            builder.config("spark.executor.cores", executor_cores)
        if driver_memory:
            builder.config("spark.driver.memory", driver_memory)
        if num_executors:
            builder.config("spark.executor.instances", num_executors)
        if jar_packages:
            builder.config("spark.jars.packages", ",".join(jar_packages))
        if spark_conf:
            for key, value in spark_conf.items():
                builder.config(key, value)

        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(log_level)
        return spark

    def stop(self):
        """Stop the Spark session"""
        if self.spark:
            self.spark.stop()


def get_spark_config() -> Dict:
    """Retrieve database and Spark configuration using managers"""
    db_configs = get_database_config()
    kafka_mgr = KafkaConfigManager()
    kafka_info = kafka_mgr.get_kafka_topics()
    
    jars = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        "mysql:mysql-connector-java:8.0.33",
        "org.mongodb.spark:mongo-spark-connector_2.12:10.5.0"
    ]

    spark_conf = {
        "spark.sql.shuffle.partitions": "4",
        "spark.jars.packages": ",".join(jars),
        "spark.driver.memory": "1g",
        "spark.sql.session.timeZone": "Asia/Ho_Chi_Minh",
        "spark.mongodb.write.connection.uri": db_configs["mongodb"].uri
    }

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", kafka_info["kafka_broker"])
    checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "data/checkpoints/kafka_to_spark")
    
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
        "jars": jars
    }
