"""Continuous CDC stream processor.

Run this process 24/7 after the bootstrap load has completed. It only listens
to Kafka CDC topics and writes changes into MongoDB.

Usage:
    python -m src.spark.stream_processor
"""
import logging
import os
import shutil
import signal
import sys
import time
from dataclasses import asdict
from datetime import datetime
from typing import Any, Dict, List, Optional

from config.database_config import get_database_config
from config.kafka_config import KafkaConfigManager
from src.spark.spark_read_kafka import (
    SparkCDCProcessor,
    _resolve_checkpoint_location,
    _resolve_starting_offsets,
    spark_run_cdc,
)

LOG_DIR = "logs"
LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"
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
                f"{LOG_DIR}/stream_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
            ),
            logging.StreamHandler(sys.stdout),
        ],
    )


def _parse_kafka_topics(
    env_topics: Optional[str],
    kafka_info: Dict[str, Any],
) -> List[str]:
    if env_topics:
        return [topic.strip() for topic in env_topics.split(",") if topic.strip()]
    return kafka_info.get("topics", [])


def _wait_for_kafka_topics(
    bootstrap: str,
    topics: List[str],
    retries: int = 60,
    delay: int = 5,
) -> None:
    """Wait until all expected CDC topics are present in Kafka."""
    from kafka.admin import KafkaAdminClient

    for attempt in range(1, retries + 1):
        client = None
        try:
            client = KafkaAdminClient(
                bootstrap_servers=bootstrap,
                request_timeout_ms=5000,
            )
            existing = client.list_topics()
            missing = [topic for topic in topics if topic not in existing]
            if not missing:
                logger.info("All %d Kafka topics available", len(topics))
                return
            logger.warning(
                "Waiting for topics (attempt %d/%d): missing %s",
                attempt,
                retries,
                missing,
            )
        except Exception:
            if attempt == retries:
                raise
            logger.warning("Waiting for Kafka (attempt %d/%d)...", attempt, retries)
        finally:
            if client:
                client.close()
        time.sleep(delay)


def _validate_java_runtime() -> None:
    if os.getenv("JAVA_HOME") or shutil.which("java"):
        return
    raise RuntimeError(
        "PySpark requires Java. Install a JDK and set JAVA_HOME or add java to PATH."
    )


def _validate_mongodb_target(mongo_cfg: Dict[str, Any]) -> None:
    uri = mongo_cfg.get("uri")
    database = mongo_cfg.get("database")
    if not uri or not database:
        raise ValueError("MongoDB URI and database are required")

    from databases.mongodb_connect import MongoDBConnect

    mongo = MongoDBConnect(
        uri=uri,
        database=database,
        max_pool_size=int(mongo_cfg.get("max_pool_size", 100)),
        min_pool_size=int(mongo_cfg.get("min_pool_size", 0)),
        server_selection_timeout_ms=int(
            mongo_cfg.get("server_selection_timeout_ms", 5000)
        ),
    )
    try:
        client, _ = mongo.connect()
        client.admin.command("ping")
        logger.info("MongoDB target is reachable: database=%s", database)
    finally:
        mongo.close()


def _build_runtime_config() -> tuple[Dict[str, Any], str, List[str]]:
    db_config = get_database_config()
    mongo_cfg = asdict(db_config["mongodb"])

    kafka_mgr = KafkaConfigManager()
    env_topics = os.getenv("KAFKA_TOPICS")
    if env_topics:
        kafka_info: Dict[str, Any] = {}
        bootstrap = (
            os.getenv("KAFKA_BOOTSTRAP_SERVERS")
            or kafka_mgr.get_kafka_broker_from_docker_compose()
        )
    else:
        kafka_info = kafka_mgr.get_kafka_topics()
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS") or kafka_info.get(
            "kafka_broker"
        )
    topics = _parse_kafka_topics(env_topics, kafka_info)

    if not bootstrap:
        raise ValueError("Missing Kafka bootstrap servers")
    if not topics:
        raise ValueError(
            "No Kafka topics configured. Run bootstrap_load first or set KAFKA_TOPICS."
        )

    return mongo_cfg, bootstrap, topics


def main() -> None:
    _configure_logging()
    logger.info(SEPARATOR_LINE)
    logger.info("CDC stream processor starting")
    logger.info(SEPARATOR_LINE)

    mongo_cfg, bootstrap, topics = _build_runtime_config()

    checkpoint = _resolve_checkpoint_location()
    starting_offsets = _resolve_starting_offsets()

    logger.info("Kafka bootstrap: %s", bootstrap)
    logger.info("Kafka topics: %s", topics)
    logger.info("Spark checkpoint: %s", checkpoint)
    logger.info("Kafka startingOffsets for fresh checkpoints: %s", starting_offsets)
    logger.info(
        "MongoDB target configured: uri_set=%s database=%s",
        bool(mongo_cfg.get("uri")),
        mongo_cfg.get("database"),
    )

    _validate_mongodb_target(mongo_cfg)
    _validate_java_runtime()
    _wait_for_kafka_topics(bootstrap, topics)

    processor: Optional[SparkCDCProcessor] = None
    running = True

    def shutdown_handler(sig: int, frame: Any) -> None:
        nonlocal running, processor
        logger.info("Shutdown signal received (%s)", signal.Signals(sig).name)
        running = False
        if processor:
            processor.stop()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    processor = spark_run_cdc(
        mongodb_config=mongo_cfg,
        kafka_bootstrap=bootstrap,
        topics=topics,
        enable_dlq=True,
    )

    logger.info("Stream processor running - PID: %d", os.getpid())

    try:
        while running:
            if processor and processor.thread and not processor.thread.is_alive():
                raise RuntimeError("Spark stream processor stopped unexpectedly")
            time.sleep(1)
    except KeyboardInterrupt:
        running = False
    finally:
        if processor:
            processor.stop()

    logger.info("Stream processor stopped cleanly")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error("Stream processor failed: %s", e, exc_info=True)
        sys.exit(1)
