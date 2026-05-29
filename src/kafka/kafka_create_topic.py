# Kafka topic and Debezium connector setup for CDC
import json
import logging
import os
from typing import Dict, Optional

import requests
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from config.kafka_config import KafkaConfigManager
from databases.mysql_connect import MySQLConnect


__all__ = [
    "KafkaCDCManager",
    "healthcheck",
    "sync_topics",
    "get_table_schema",
    "clear_schema_cache",
    "get_schema_cache_info",
    "setup_kafka_cdc",
]


logger = logging.getLogger(__name__)


class KafkaCDCManager:
    def __init__(
        self,
        kafka_broker: Optional[str] = None,
        topics: Optional[list] = None,
        debezium_url: Optional[str] = None,
    ) -> None:
        self.config_mgr = KafkaConfigManager()
        self.kafka_broker = kafka_broker
        self.topics = topics
        self.debezium_url = debezium_url
        self._schema_cache: dict = {}

    def create_topics_if_not_exists(self) -> bool:
        # Idempotent: safe to call multiple times
        kafka_broker = self.kafka_broker or self.config_mgr.get_kafka_topics()["kafka_broker"]
        topics = self.topics or self.config_mgr.get_kafka_topics()["topics"]
        
        if not topics:
            logger.warning("No topics configured for creation")
            return True

        logger.info("Checking Kafka Topics: %s", topics)
        admin_client = None
        try:
            # Configurable timeouts and retries
            request_timeout_ms = int(os.getenv("KAFKA_REQUEST_TIMEOUT_MS", "30000"))
            admin_client = KafkaAdminClient(
                bootstrap_servers=kafka_broker, 
                request_timeout_ms=request_timeout_ms,
                connections_max_idle_ms=int(os.getenv("KAFKA_CONNECTIONS_MAX_IDLE_MS", "540000"))
            )
            
            # Get existing topics
            existing_topics = admin_client.list_topics()
            logger.debug("Existing topics: %s", list(existing_topics))
            
            # Filter to only create topics that don't exist
            topics_to_create = [topic for topic in topics if topic not in existing_topics]
            
            if not topics_to_create:
                logger.info("All %d configured topics already exist", len(topics))
                return True
            
            # Create missing topics with optimized configuration
            topic_params = self.config_mgr.get_topic_creation_params()
            new_topics = [
                NewTopic(
                    name=topic,
                    num_partitions=topic_params["num_partitions"],
                    replication_factor=topic_params["replication_factor"],
                    topic_configs={
                        "compression.type": topic_params["compression_type"],
                        "retention.ms": str(topic_params["retention_ms"]),
                        "cleanup.policy": topic_params["cleanup_policy"],
                        "min.insync.replicas": str(topic_params["min_insync_replicas"]),
                        "segment.ms": os.getenv("KAFKA_SEGMENT_MS", "86400000"),  # 1 day
                        "flush.ms": os.getenv("KAFKA_FLUSH_MS", "9223372036854775807"),  # Don't force flush
                    }
                )
                for topic in topics_to_create
            ]
            
            admin_client.create_topics(new_topics=new_topics, validate_only=False)
            
            logger.info("Created %d new topics: %s", len(topics_to_create), topics_to_create)
            return True
            
        except TopicAlreadyExistsError as e:
            logger.info("Some topics already exist: %s", e)
            return True
        except Exception as e:
            logger.error("Failed to create topics from %s: %s", kafka_broker, e, exc_info=True)
            return False
        finally:
            if admin_client:
                admin_client.close()


    def create_connector_if_not_exists(self) -> bool:
        # Create Debezium CDC connector (idempotent)
        debezium_url = self.debezium_url or self.config_mgr.get_debezium_url_from_docker_compose()
        debezium_config = self.config_mgr.get_debezium_config()
        connector_config = {"name": "mysql-cdc-connector", "config": debezium_config}

        logger.info("Checking Debezium Connector at %s", debezium_url)
        try:
            response = requests.post(
                debezium_url,
                headers={"Content-Type": "application/json"},
                data=json.dumps(connector_config),
                timeout=10,
            )
            if response.status_code in [200, 201]:
                logger.info("Connector activated successfully!")
                return True
            elif response.status_code == 409:
                logger.info("Connector already exists and is running.")
                return True
            else:
                logger.error("Debezium error (status %d): %s", response.status_code, response.text)
                return False
        except requests.exceptions.Timeout:
            logger.error("Timeout reaching Debezium API at %s", debezium_url)
            return False
        except Exception as e:
            logger.error("Could not reach Debezium API: %s", e)
            return False

    def healthcheck(self) -> Dict:
        # Check health of Kafka broker and Debezium connector
        health_status = {}
        
        # Check Kafka broker connectivity
        kafka_broker = self.kafka_broker or self.config_mgr.get_kafka_topics()["kafka_broker"]
        try:
            admin_client = KafkaAdminClient(bootstrap_servers=kafka_broker, request_timeout_ms=5000)
            admin_client.list_topics()
            admin_client.close()
            logger.info("Kafka broker %s is healthy", kafka_broker)
            health_status["kafka_broker"] = {"status": "healthy", "broker": kafka_broker}
        except Exception as e:
            logger.error("Kafka broker %s is unhealthy: %s", kafka_broker, e)
            health_status["kafka_broker"] = {
                "status": "unhealthy",
                "broker": kafka_broker,
                "error": str(e),
            }
        
        # Check Debezium connector API connectivity
        debezium_url = self.debezium_url or self.config_mgr.get_debezium_url_from_docker_compose()
        try:
            response = requests.get(debezium_url, timeout=5)
            if response.status_code == 200:
                logger.info("Debezium connector API at %s is healthy", debezium_url)
                health_status["debezium_connector"] = {"status": "healthy", "url": debezium_url}
            else:
                logger.warning("Debezium connector API returned status %d", response.status_code)
                health_status["debezium_connector"] = {
                    "status": "unhealthy",
                    "url": debezium_url,
                    "status_code": response.status_code,
                }
        except Exception as e:
            logger.error("Debezium connector API at %s is unreachable: %s", debezium_url, e)
            health_status["debezium_connector"] = {
                "status": "unhealthy",
                "url": debezium_url,
                "error": str(e),
            }
        
        all_healthy = all(v["status"] == "healthy" for v in health_status.values())
        health_status["overall"] = "healthy" if all_healthy else "unhealthy"
        return health_status

    def sync_topics(self) -> Dict:
        # Sync Kafka topics with configured tables
        kafka_broker = self.kafka_broker or self.config_mgr.get_kafka_topics()["kafka_broker"]
        configured_topics = self.topics or self.config_mgr.get_kafka_topics()["topics"]
        
        sync_result = {
            "created_topics": [],
            "deleted_topics": [],
            "status": "success",
        }
        
        if not configured_topics:
            logger.warning("No topics configured for sync")
            return sync_result
        
        admin_client = None
        try:
            request_timeout_ms = int(os.getenv("KAFKA_REQUEST_TIMEOUT_MS", "30000"))
            admin_client = KafkaAdminClient(
                bootstrap_servers=kafka_broker, 
                request_timeout_ms=request_timeout_ms
            )
            existing_topics = admin_client.list_topics()
            
            # Create topics that don't exist
            topics_to_create = [topic for topic in configured_topics if topic not in existing_topics]
            if topics_to_create:
                topic_params = self.config_mgr.get_topic_creation_params()
                new_topics = [
                    NewTopic(
                        name=topic,
                        num_partitions=topic_params["num_partitions"],
                        replication_factor=topic_params["replication_factor"],
                        topic_configs={
                            "compression.type": topic_params["compression_type"],
                            "retention.ms": str(topic_params["retention_ms"]),
                            "cleanup.policy": topic_params["cleanup_policy"],
                            "min.insync.replicas": str(topic_params["min_insync_replicas"]),
                            "segment.ms": os.getenv("KAFKA_SEGMENT_MS", "86400000"),
                            "flush.ms": os.getenv("KAFKA_FLUSH_MS", "9223372036854775807"),
                        }
                    )
                    for topic in topics_to_create
                ]
                admin_client.create_topics(new_topics=new_topics, validate_only=False)
                sync_result["created_topics"] = topics_to_create
                logger.info("Created %d new topics: %s", len(topics_to_create), topics_to_create)
            
            # Delete topics that are not in configured list (except internal topics)
            topics_to_delete = [
                topic
                for topic in existing_topics
                if topic not in configured_topics and not topic.startswith("_")
            ]
            if topics_to_delete:
                admin_client.delete_topics(topics=topics_to_delete)
                sync_result["deleted_topics"] = topics_to_delete
                logger.info("Deleted %d orphaned topics: %s", len(topics_to_delete), topics_to_delete)
            
            logger.info("Topic sync completed successfully")
            
        except TopicAlreadyExistsError as e:
            logger.warning("Some topics already exist during sync: %s", e)
        except Exception as e:
            logger.error("Failed to sync topics: %s", e, exc_info=True)
            sync_result["status"] = "failed"
            sync_result["error"] = str(e)
        finally:
            if admin_client:
                admin_client.close()
        
        return sync_result

    def get_table_schema(self, table_name: str) -> StructType:
        # Get table schema with caching to avoid redundant queries
        # Return cached schema if available
        if table_name in self._schema_cache:
            logger.debug("Using cached schema for table: %s", table_name)
            return self._schema_cache[table_name]

        logger.info("Fetching fresh schema for table: %s", table_name)
        try:
            mysql_cfg = self.config_mgr.get_mysql_connection_dict()
            with MySQLConnect.from_config(mysql_cfg) as db:
                db.cursor.execute(f"DESCRIBE {table_name}")
                columns = db.cursor.fetchall()
                fields = []
                
                for col_info in columns:
                    col_name = col_info[0]
                    col_type = col_info[1]
                    col_nullable = col_info[2].upper() == "YES"
                    
                    # Convert MySQL type to Spark type
                    spark_type = self._mysql_type_to_spark_type(col_type)
                    fields.append(StructField(col_name, spark_type, col_nullable))
                
                # Create and cache the schema
                schema = StructType(fields)
                self._schema_cache[table_name] = schema
                logger.info("Schema cached for table %s with %d fields", table_name, len(fields))
                return schema
                
        except Exception as e:
            logger.error("Error fetching schema for %s: %s", table_name, e, exc_info=True)
            # Return default schema with raw_data field as fallback
            default_schema = StructType([StructField("raw_data", StringType(), True)])
            self._schema_cache[table_name] = default_schema
            return default_schema

    def clear_schema_cache(self, table_name: Optional[str] = None) -> None:
        # Clear schema cache for table or all tables
        if table_name:
            if table_name in self._schema_cache:
                del self._schema_cache[table_name]
                logger.info("Cleared schema cache for table: %s", table_name)
        else:
            self._schema_cache.clear()
            logger.info("Cleared entire schema cache")

    def get_schema_cache_info(self) -> Dict:
        # Get schema cache information
        return {
            "cache_size": len(self._schema_cache),
            "cached_tables": list(self._schema_cache.keys()),
        }

    def _mysql_type_to_spark_type(self, mysql_type: str):
        # Convert MySQL column type to PySpark SQL type
        mysql_type_lower = mysql_type.lower()
        
        # Handle types with length/precision specifications
        if "varchar" in mysql_type_lower or "char" in mysql_type_lower or "text" in mysql_type_lower:
            return StringType()
        elif "bool" in mysql_type_lower or "bit" in mysql_type_lower:
            return BooleanType()
        elif "bigint" in mysql_type_lower:
            return LongType()
        elif "int" in mysql_type_lower:
            return IntegerType()
        elif "float" in mysql_type_lower or "double" in mysql_type_lower or "decimal" in mysql_type_lower:
            return DoubleType()
        elif "datetime" in mysql_type_lower or "timestamp" in mysql_type_lower:
            return TimestampType()
        elif "date" in mysql_type_lower:
            return DateType()
        else:
            # Default to string for unknown types
            logger.warning("Unknown MySQL type '%s', defaulting to StringType", mysql_type)
            return StringType()


def healthcheck() -> Dict:
    return KafkaCDCManager().healthcheck()


def sync_topics(kafka_broker: Optional[str] = None, topics: Optional[list] = None) -> Dict:
    mgr = KafkaCDCManager(kafka_broker=kafka_broker, topics=topics)
    return mgr.sync_topics()


def get_table_schema(
    table_name: str, kafka_broker: Optional[str] = None, topics: Optional[list] = None
) -> StructType:
    mgr = KafkaCDCManager(kafka_broker=kafka_broker, topics=topics)
    return mgr.get_table_schema(table_name)


def clear_schema_cache(
    table_name: Optional[str] = None, kafka_broker: Optional[str] = None, topics: Optional[list] = None
) -> None:
    mgr = KafkaCDCManager(kafka_broker=kafka_broker, topics=topics)
    mgr.clear_schema_cache(table_name)


def get_schema_cache_info(kafka_broker: Optional[str] = None, topics: Optional[list] = None) -> dict:

    mgr = KafkaCDCManager(kafka_broker=kafka_broker, topics=topics)
    return mgr.get_schema_cache_info()


def setup_kafka_cdc() -> list:
    # Setup Kafka topics and Debezium CDC connector
    mgr = KafkaCDCManager()
    mgr.create_topics_if_not_exists()
    mgr.create_connector_if_not_exists()
    return mgr.config_mgr.get_kafka_topics()["topics"]
