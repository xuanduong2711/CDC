"""Kafka and Debezium configuration"""
import os
import yaml
import logging
from typing import Optional
from dataclasses import asdict
from databases.mysql_connect import MySQLConnect


logger = logging.getLogger(__name__)


class KafkaConfigManager:
    """Manager that lazily loads database and kafka configs and provides
    helpers for topics, broker, and Debezium config.

    Instantiating this class does not read environment variables until a
    getter is called.
    """
    def __init__(self):
        self._db_config = None
        self._mysql_cfg = None
        self._topics_config = None
        self._kafka_broker = None

    def _ensure_db(self):
        if self._db_config is None:
            from config.database_config import get_database_config
            self._db_config = get_database_config()
            self._mysql_cfg = self._db_config["mysql"]

    def get_kafka_broker_from_docker_compose(self) -> str:
        compose_file = "docker-compose.yaml"
        if self._kafka_broker:
            return self._kafka_broker

        if not os.path.exists(compose_file):
            logger.warning("docker-compose.yaml not found, using default")
            return "localhost:29092"
        try:
            with open(compose_file, "r") as f:
                compose = yaml.safe_load(f)

            kafka_service = compose.get("services", {}).get("kafka", {})
            env = kafka_service.get("environment", {})

            advertised_listeners = env.get("KAFKA_ADVERTISED_LISTENERS", "")
            for listener in advertised_listeners.split(","):
                if "EXTERNAL" in listener:
                    parts = listener.split("://")
                    if len(parts) == 2:
                        return parts[1].split(":")[0] + ":29092"

            return "localhost:29092"
        except Exception as e:
            logger.error("Failed to parse docker-compose.yaml: %s", e)
            return "localhost:29092"

    def get_mysql_connection_dict(self) -> dict:
        self._ensure_db()
        return asdict(self._mysql_cfg)

    def get_mysql_tables(self) -> list:
        self._ensure_db()
        try:
            with MySQLConnect.from_config(asdict(self._mysql_cfg)) as db:
                db.cursor.execute("SHOW TABLES")
                tables = [t[0] for t in db.cursor.fetchall()]
                logger.info("Found %d tables", len(tables))
                return tables
        except Exception as e:
            logger.error("Failed to get tables: %s", e)
            return []

    def get_kafka_topics(self) -> dict:
        self._ensure_db()
        kafka_broker = self.get_kafka_broker_from_docker_compose()
        topic_prefix = "dbserver1"
        database_name = self._mysql_cfg.database

        tables = self.get_mysql_tables()
        if not tables:
            logger.error("No tables found in MySQL database %s", database_name)
            tables = []

        topics = [f"{topic_prefix}.{database_name}.{table}" for table in tables]

        return {
            "kafka_broker": kafka_broker,
            "topics": topics,
            "topic_prefix": topic_prefix,
            "database_name": database_name,
        }

    def get_kafka_config(self) -> dict:
        self._ensure_db()
        kafka_broker = self.get_kafka_broker_from_docker_compose()
        debezium_url = self.get_debezium_url_from_docker_compose()
        tables = self.get_mysql_tables()

        return {
            "kafka_broker": kafka_broker,
            "debezium_url": debezium_url,
            "topic_prefix": "dbserver1",
            "schema_history_kafka": "kafka:9092",
            "database_hostname": "mysql",
            "database_port": str(self._mysql_cfg.port),
            "database_user": self._mysql_cfg.user,
            "database_password": self._mysql_cfg.password,
            "database_name": self._mysql_cfg.database,
            "database_server_id": "184054",
            "table_names": tables,
        }

    def get_debezium_url_from_docker_compose(self) -> str:
        """Get Debezium REST API URL from docker-compose.yaml"""
        compose_file = "docker-compose.yaml"
        try:
            with open(compose_file, "r") as f:
                compose = yaml.safe_load(f)
            debezium_service = compose.get("services", {}).get("debezium", {})
            ports = debezium_service.get("ports", [])
            if ports:
                # Extract port from format like "8083:8083"
                port = ports[0].split(":")[0]
                return f"http://localhost:{port}/connectors"
            return "http://localhost:8083/connectors"
        except Exception as e:
            logger.warning("Failed to parse debezium_url from docker-compose: %s, using default", e)
            return "http://localhost:8083/connectors"

    def get_debezium_config(self) -> dict:
        """Get Debezium connector config by composing helper methods"""
        cfg = self.get_kafka_config()
        return {
            **self._debezium_connector_metadata(),
            **self._debezium_database_config(cfg),
            **self._debezium_schema_history_config(cfg),
        }

    def _debezium_connector_metadata(self) -> dict:
        """Debezium connector class and task settings"""
        return {
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "tasks.max": "1",
        }

    def _debezium_database_config(self, cfg: dict) -> dict:
        """Database connection and server settings"""
        # Map cfg keys to debezium keys for cleaner code
        mapping = {
            "database.hostname": "database_hostname",
            "database.port": "database_port",
            "database.user": "database_user",
            "database.password": "database_password",
            "database.server.id": "database_server_id",
            "topic.prefix": "topic_prefix",
            "database.include.list": "database_name",
        }
        return {dz_key: cfg[cfg_key] for dz_key, cfg_key in mapping.items()}

    def _debezium_schema_history_config(self, cfg: dict) -> dict:
        """Schema history Kafka settings"""
        return {
            "schema.history.internal.kafka.bootstrap.servers": cfg["schema_history_kafka"],
            "schema.history.internal.kafka.topic": f"schema-changes.{cfg['database_name'].lower()}",
        }

    def get_topic_creation_params(self) -> dict:
        """Get topic creation parameters (num_partitions and replication_factor)
        
        Returns:
            dict: Topic creation parameters with keys 'num_partitions' and 'replication_factor'
        """
        return {
            "num_partitions": 10,
            "replication_factor": 3,
        }


# Use KafkaConfigManager class directly: manager = KafkaConfigManager()
