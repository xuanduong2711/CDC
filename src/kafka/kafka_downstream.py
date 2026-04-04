# CDC downstream processor - consumes and validates CDC messages from Kafka
import json
import logging
import os
import signal
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from src.kafka.debezium_cdc import (
    BinlogValidator,
    read_cdc_events_from_kafka,
    get_kafka_bootstrap as get_bootstrap_debezium,
    get_target_topics as get_topics_debezium,
)
from src.kafka.kafka_create_topic import KafkaCDCManager, healthcheck as kafka_healthcheck
from src.kafka.kafka_validate import CDCMessageValidator

__all__ = [
    "CDCDownstreamProcessor",
    "run_downstream",
    "check_kafka_health",
    "get_kafka_config",
]

LOG_DIR = "logs"
DATA_DIR = "data"
os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)

LOG_FILE = os.path.join(LOG_DIR, f"cdc_downstream_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class CDCDownstreamProcessor:
    def __init__(
        self,
        bootstrap_servers: str,
        topic_name: str,
        validate_binlog: bool = True,
        validate_data: bool = False,
        enable_validation: bool = True,
        auto_offset_reset: str = "latest",
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic_name = topic_name
        self.validate_binlog = validate_binlog
        self.validate_data = validate_data
        self.enable_validation = enable_validation
        self.auto_offset_reset = auto_offset_reset
        self.validator = CDCMessageValidator() if enable_validation else None
        self.collected_messages: List[Dict] = []
        self.running = True
        self.stats = {
            'total': 0,
            'valid': 0,
            'invalid': 0,
            'duplicates': 0,
            'missing_data': 0,
            'invalid_ops': 0,
            'by_operation': {},
        }
    
    def process_message(self, cdc_data: Dict) -> None:
        self.stats['total'] += 1
        
        if self.enable_validation and self.validator:
            is_valid, error = self.validator.validate_message_structure(cdc_data)
            if not is_valid:
                self.stats['invalid'] += 1
                logger.warning("Invalid message: %s", error)
                return
            
            op = cdc_data.get('op', '')
            is_valid, _ = self.validator.validate_operation(op)
            if not is_valid:
                self.stats['invalid_ops'] += 1
                self.stats['invalid'] += 1
                logger.warning("Invalid op: %s", op)
                return
            
            if self.validator.check_duplicate(cdc_data):
                self.stats['duplicates'] += 1
            
            has_missing, missing_errors = self.validator.check_missing_data(cdc_data)
            if not has_missing:
                self.stats['missing_data'] += len(missing_errors)
                for err in missing_errors:
                    logger.warning("%s", err)
            
            op = cdc_data.get('op', 'unknown')
            self.stats['by_operation'][op] = self.stats['by_operation'].get(op, 0) + 1
        
        self.collected_messages.append(cdc_data)
        self.stats['valid'] += 1
        self._log_message(cdc_data)
    
    def _log_message(self, cdc_data: Dict) -> None:
        op = cdc_data.get('op', '?')
        source = cdc_data.get('source', {})
        table = source.get('table', 'unknown')
        ts_ms = cdc_data.get('timestamp', 0)
        op_desc = BinlogValidator.get_operation_description(op)
        logger.info("[%s] Table: %s | Timestamp: %s", op_desc, table, ts_ms)
        
        if cdc_data.get('after'):
            logger.info("  AFTER: %s", json.dumps(cdc_data['after']))
        if cdc_data.get('before'):
            logger.info("  BEFORE: %s", json.dumps(cdc_data['before']))
    
    def run(self, max_messages: Optional[int] = None) -> Dict:
        logger.info("=" * 60)
        logger.info("CDC Downstream Processor Started")
        logger.info("Topic: %s", self.topic_name)
        logger.info("Bootstrap: %s", self.bootstrap_servers)
        logger.info("Validation: %s", self.enable_validation)
        logger.info("=" * 60)
        
        try:
            read_cdc_events_from_kafka(
                bootstrap_servers=self.bootstrap_servers,
                topic_name=self.topic_name,
                message_handler=self.process_message,
                auto_offset_reset=self.auto_offset_reset,
                validate_binlog=self.validate_binlog,
                validate_data=self.validate_data,
            )
        except Exception as e:
            logger.error("Error: %s", e, exc_info=True)
        
        return self.get_stats()
    
    def get_stats(self) -> Dict:
        return self.stats
    
    def get_grouped_messages(self) -> Dict[str, List[Dict]]:
        grouped: Dict[str, List[Dict]] = {}
        for msg in self.collected_messages:
            op = msg.get('op', 'unknown')
            if op not in grouped:
                grouped[op] = []
            grouped[op].append(msg)
        return grouped
    
    def stop(self) -> None:
        self.running = False


def check_kafka_health() -> bool:
    health = kafka_healthcheck()
    logger.info("Health check: %s", health)
    return health.get("overall") == "healthy"


def get_kafka_config() -> Tuple[str, List[str]]:
    try:
        bootstrap = get_bootstrap_debezium()
    except Exception:
        bootstrap = KafkaCDCManager().config_mgr.get_kafka_topics()["kafka_broker"]
    
    try:
        topics = get_topics_debezium()
    except Exception:
        topics = KafkaCDCManager().config_mgr.get_kafka_topics()["topics"]
    
    return bootstrap, topics


def run_downstream(
    bootstrap_servers: Optional[str] = None,
    topic_name: Optional[str] = None,
    max_messages: Optional[int] = None,
    validate: bool = True,
) -> Dict:
    if not bootstrap_servers or not topic_name:
        bootstrap_servers, topics = get_kafka_config()
        if not topics:
            logger.error("No topics found!")
            return {}
        topic_name = topic_name or topics[0]
    
    if not check_kafka_health():
        logger.error("Kafka health check failed!")
        return {}
    
    processor = CDCDownstreamProcessor(
        bootstrap_servers=bootstrap_servers,
        topic_name=topic_name,
        enable_validation=validate,
    )
    
    return processor.run(max_messages=max_messages)


def _signal_handler(signum: int, frame) -> None:
    logger.info("Stopping...")


signal.signal(signal.SIGINT, _signal_handler)
