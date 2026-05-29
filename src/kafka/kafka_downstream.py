"""CDC downstream processor - reads from Kafka, validates, and processes CDC messages"""
import json
import logging
import os
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from src.kafka.debezium_cdc import (
    read_cdc_events_from_kafka,
    get_kafka_bootstrap as get_bootstrap,
    get_target_topics as get_topics,
)
from src.kafka.kafka_create_topic import KafkaCDCManager, healthcheck as kafka_healthcheck
from src.kafka.kafka_validate import CDCMessageValidator

__all__ = ["CDCDownstreamProcessor", "run_downstream", "check_kafka_health", "get_kafka_config"]

LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(f"{LOG_DIR}/cdc_downstream_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def _op_desc(op: str) -> str:
    return {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "READ"}.get(op, f"UNKNOWN({op})")


class CDCDownstreamProcessor:
    def __init__(self, bootstrap_servers: str, topic_name: str, enable_validation: bool = True, auto_offset_reset: str = "latest"):
        self.bootstrap_servers = bootstrap_servers
        self.topic_name = topic_name
        self.enable_validation = enable_validation
        self.auto_offset_reset = auto_offset_reset
        self.validator = CDCMessageValidator() if enable_validation else None
        self.messages: List[Dict] = []
        self.stats = {"total": 0, "valid": 0, "invalid": 0, "duplicates": 0, "missing_data": 0, "invalid_ops": 0, "by_op": {}}

    def process(self, cdc_data: Dict) -> None:
        self.stats["total"] += 1

        if self.enable_validation and self.validator:
            is_valid, error = self.validator.validate_message_structure(cdc_data)
            if not is_valid:
                self.stats["invalid"] += 1
                logger.warning(f"Invalid: {error}")
                return

            op = cdc_data.get("op", "")
            is_valid, _ = self.validator.validate_operation(op)
            if not is_valid:
                self.stats["invalid_ops"] += 1
                self.stats["invalid"] += 1
                logger.warning(f"Invalid op: {op}")
                return

            if self.validator.check_duplicate(cdc_data):
                self.stats["duplicates"] += 1

            has_missing, errors = self.validator.check_missing_data(cdc_data)
            if not has_missing:
                self.stats["missing_data"] += len(errors)
                for err in errors:
                    logger.warning(err)

            op = cdc_data.get("op", "unknown")
            self.stats["by_op"][op] = self.stats["by_op"].get(op, 0) + 1

        self.messages.append(cdc_data)
        self.stats["valid"] += 1
        self._log(cdc_data)

    def _log(self, cdc_data: Dict) -> None:
        op = cdc_data.get("op", "?")
        table = cdc_data.get("source", {}).get("table", "unknown")
        ts = cdc_data.get("timestamp", 0)
        logger.info(f"[{_op_desc(op)}] Table: {table} | TS: {ts}")
        if cdc_data.get("after"):
            logger.info(f"  AFTER: {json.dumps(cdc_data['after'])}")
        if cdc_data.get("before"):
            logger.info(f"  BEFORE: {json.dumps(cdc_data['before'])}")

    def run(self) -> Dict:
        logger.info(f"CDC Processor started | Topic: {self.topic_name} | Validation: {self.enable_validation}")

        try:
            read_cdc_events_from_kafka(
                bootstrap_servers=self.bootstrap_servers,
                topic_name=self.topic_name,
                message_handler=self.process,
                auto_offset_reset=self.auto_offset_reset,
            )
        except Exception as e:
            logger.error(f"Error: {e}", exc_info=True)

        return self.stats

    def get_stats(self) -> Dict:
        return self.stats

    def get_grouped(self) -> Dict[str, List[Dict]]:
        grouped = {}
        for msg in self.messages:
            op = msg.get("op", "unknown")
            grouped.setdefault(op, []).append(msg)
        return grouped


def check_kafka_health() -> bool:
    health = kafka_healthcheck()
    logger.info(f"Health: {health}")
    return health.get("overall") == "healthy"


def get_kafka_config() -> Tuple[str, List[str]]:
    try:
        bootstrap = get_bootstrap()
    except Exception:
        bootstrap = KafkaCDCManager().config_mgr.get_kafka_topics()["kafka_broker"]

    try:
        topics = get_topics()
    except Exception:
        topics = KafkaCDCManager().config_mgr.get_kafka_topics()["topics"]

    return bootstrap, topics


def run_downstream(bootstrap_servers: Optional[str] = None, topic_name: Optional[str] = None, validate: bool = True) -> Dict:
    if not bootstrap_servers or not topic_name:
        bootstrap_servers, topics = get_kafka_config()
        if not topics:
            logger.error("No topics found!")
            return {}
        topic_name = topic_name or topics[0]

    if not check_kafka_health():
        logger.error("Kafka not healthy!")
        return {}

    return CDCDownstreamProcessor(bootstrap_servers, topic_name, enable_validation=validate).run()
