"""One-time CDC bootstrap load.

Run once to initialize MySQL schema, load the initial dataset, create Kafka
CDC topics, and register the Debezium connector. This module exits when the
bootstrap work is complete.

Usage:
    python -m src.spark.bootstrap_load
"""
import logging
import os
import sys
import time
from dataclasses import asdict
from datetime import datetime
from typing import Any, Dict

from config.database_config import get_database_config
from config.kafka_config import KafkaConfigManager
from databases.mysql_connect import MySQLConnect
from databases.schema_manager import create_mysql_schema
from src.kafka.kafka_create_topic import healthcheck, setup_kafka_cdc
from src.spark.spark_transformation import (
    create_spark_session,
    load_json_data,
    transform_event_tables,
    transform_for_mysql,
)
from src.spark.spark_write_mysql import SparkWriteMySql

LOG_DIR = "logs"
LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"
MYSQL_TABLE_NAME = "GITHUB_EVENTS"
SEPARATOR_LINE = "=" * 50
logger = logging.getLogger(__name__)


def _configure_logging() -> None:
    """Configure logging only when the executable entrypoint runs."""
    os.makedirs(LOG_DIR, exist_ok=True)
    logging.basicConfig(
        force=True,
        level=logging.INFO,
        format=LOG_FORMAT,
        handlers=[
            logging.FileHandler(
                f"{LOG_DIR}/bootstrap_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
            ),
            logging.StreamHandler(sys.stdout),
        ],
    )


def _wait_for_mysql(
    mysql_cfg: Dict[str, Any],
    retries: int = 30,
    delay: int = 2,
) -> None:
    """Wait until MySQL accepts pooled application connections."""
    for attempt in range(1, retries + 1):
        try:
            with MySQLConnect.from_config(mysql_cfg):
                logger.info("MySQL ready after %d attempts", attempt)
                return
        except Exception:
            if attempt == retries:
                raise
            logger.warning("Waiting for MySQL (attempt %d/%d)...", attempt, retries)
            time.sleep(delay)


def _get_kafka_bootstrap(kafka_mgr: KafkaConfigManager) -> str:
    return (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or kafka_mgr.get_kafka_broker_from_docker_compose()
    )


def _wait_for_kafka(
    kafka_mgr: KafkaConfigManager,
    retries: int = 30,
    delay: int = 3,
) -> None:
    """Wait for the Kafka broker without requiring CDC topics to exist yet."""
    from kafka.admin import KafkaAdminClient

    bootstrap = _get_kafka_bootstrap(kafka_mgr)
    for attempt in range(1, retries + 1):
        client = None
        try:
            client = KafkaAdminClient(
                bootstrap_servers=bootstrap,
                request_timeout_ms=5000,
            )
            client.list_topics()
            logger.info("Kafka ready after %d attempts", attempt)
            return
        except Exception:
            if attempt == retries:
                raise
            logger.warning("Waiting for Kafka (attempt %d/%d)...", attempt, retries)
            time.sleep(delay)
        finally:
            if client:
                client.close()


def setup_databases(mysql_cfg: Dict[str, Any]) -> None:
    """Create MySQL schema for the initial load."""
    logger.info("Creating MySQL schema...")
    with MySQLConnect.from_config(mysql_cfg) as db:
        create_mysql_schema(db.connection, db.cursor, database=mysql_cfg["database"])
    logger.info("MySQL schema ready")


def load_data_to_mysql(mysql_cfg: Dict[str, Any]) -> None:
    """Load initial source data into MySQL and then stop Spark."""
    logger.info("Loading initial GitHub Archive data into MySQL...")
    spark = create_spark_session(app_name="cdc_bootstrap_load")
    try:
        df = load_json_data(spark)
        df_mysql = transform_for_mysql(df)
        detail_tables = transform_event_tables(df)

        writer = SparkWriteMySql(spark.spark, mysql_cfg)
        writer.write_to_mysql(df_mysql, MYSQL_TABLE_NAME, mode="append")

        for table_name, table_df in detail_tables.items():
            logger.info("Writing detail table: %s", table_name)
            writer.write_to_mysql(table_df, table_name, mode="append")

        logger.info("Initial data loading complete")
    finally:
        spark.stop()


def setup_kafka_and_debezium() -> None:
    """Create CDC topics and register the Debezium connector."""
    logger.info("Setting up Kafka topics and Debezium connector...")
    setup_kafka_cdc()
    status = healthcheck()
    logger.info("Kafka health: %s", status)
    all_healthy = all(
        v.get("status") == "healthy"
        for v in status.values()
        if isinstance(v, dict) and "status" in v
    )
    if not all_healthy:
        logger.warning("Some Kafka/Debezium components are unhealthy: %s", status)


def main() -> None:
    _configure_logging()
    logger.info(SEPARATOR_LINE)
    logger.info("CDC bootstrap load starting")
    logger.info(SEPARATOR_LINE)

    db_config = get_database_config()
    mysql_cfg = asdict(db_config["mysql"])
    kafka_mgr = KafkaConfigManager()

    _wait_for_mysql(mysql_cfg)
    setup_databases(mysql_cfg)
    load_data_to_mysql(mysql_cfg)
    _wait_for_kafka(kafka_mgr)
    setup_kafka_and_debezium()

    logger.info(SEPARATOR_LINE)
    logger.info("Bootstrap load completed successfully")
    logger.info(SEPARATOR_LINE)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error("Bootstrap load failed: %s", e, exc_info=True)
        sys.exit(1)
