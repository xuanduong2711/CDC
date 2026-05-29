"""CDC consumer from Kafka"""
import json
import logging
from typing import Any, Callable, Dict, List, Optional, Tuple

from kafka import KafkaConsumer

from config.kafka_config import KafkaConfigManager
from databases.mysql_connect import MySQLConnect
from src.kafka.kafka_create_topic import KafkaCDCManager

__all__ = [
    "CDCDataValidator",
    "read_cdc_events_from_kafka",
    "get_kafka_bootstrap",
    "get_target_topics",
]

logger = logging.getLogger(__name__)


class CDCDataValidator:
    def __init__(self, mysql_config: Dict) -> None:
        self.mysql_config = mysql_config
        self._schema_cache: Dict[str, Dict[str, str]] = {}

    def get_column_types(self, table_name: str) -> Dict[str, str]:
        if table_name in self._schema_cache:
            return self._schema_cache[table_name]
        try:
            with MySQLConnect.from_config(self.mysql_config) as db:
                db.cursor.execute(f"DESCRIBE {table_name}")
                columns = db.cursor.fetchall()
                col_types = {col[0]: col[1].lower() for col in columns}
                self._schema_cache[table_name] = col_types
                return col_types
        except Exception as e:
            logger.error("Failed to get column types for %s: %s", table_name, e)
            return {}

    def validate_data(self, cdc_data: Dict, table_name: str) -> Tuple[bool, List[str]]:
        errors = []
        column_types = self.get_column_types(table_name)
        if not column_types:
            return False, [f"Could not retrieve schema for table: {table_name}"]
        for data_key in ['before', 'after']:
            if data_key not in cdc_data or not cdc_data[data_key]:
                continue
            data = cdc_data[data_key]
            if not isinstance(data, dict):
                errors.append(f"{data_key} data is not a dictionary")
                continue
            for col_name, col_value in data.items():
                if col_name not in column_types:
                    errors.append(f"Unknown column '{col_name}' in {data_key}")
                else:
                    col_type = column_types[col_name]
                    if not self._validate_value(col_value, col_type):
                        errors.append(f"{data_key}.{col_name}: type mismatch")
        return len(errors) == 0, errors

    def _validate_value(self, value: Any, col_type: str) -> bool:
        if value is None:
            return True
        if col_type.startswith('int') or col_type in ('bigint', 'smallint', 'tinyint'):
            return isinstance(value, int)
        if col_type.startswith('decimal') or col_type in ('float', 'double'):
            return isinstance(value, (int, float))
        if col_type.startswith('varchar') or col_type.startswith('char') or col_type == 'text':
            return isinstance(value, str)
        if col_type in ('datetime', 'timestamp'):
            return isinstance(value, (str, int))
        if col_type == 'json':
            return isinstance(value, (str, dict, list))
        return True


def read_cdc_events_from_kafka(
    bootstrap_servers: str,
    topic_name: str,
    message_handler: Callable[[Dict], None],
    auto_offset_reset: str = "latest",
    max_poll_records: int = 100,
    validate_data: bool = False
) -> Dict:
    logger.info("Creating Kafka consumer for topic: %s", topic_name)
    
    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=bootstrap_servers.split(','),
        auto_offset_reset=auto_offset_reset,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        group_id=f"debezium-consumer-{topic_name}",
        max_poll_records=max_poll_records,
        consumer_timeout_ms=1000
    )
    
    stats: Dict = {'total': 0, 'valid': 0, 'invalid': 0, 'errors': []}
    data_validator: Optional[CDCDataValidator] = None
    
    if validate_data:
        kafka_cfg = KafkaConfigManager()
        data_validator = CDCDataValidator(kafka_cfg.get_mysql_connection_dict())
    
    try:
        logger.info("Starting to consume messages from topic: %s", topic_name)
        for message in consumer:
            try:
                stats['total'] += 1
                debezium_event = message.value
                
                if 'payload' not in debezium_event:
                    stats['invalid'] += 1
                    stats['errors'].append("Missing payload")
                    continue
                
                payload = debezium_event['payload']
                cdc_data = {
                    'op': payload.get('op'),
                    'before': payload.get('before'),
                    'after': payload.get('after'),
                    'source': payload.get('source', {}),
                    'timestamp': payload.get('ts_ms')
                }
                
                if validate_data and data_validator:
                    table_name = cdc_data.get('source', {}).get('table', '')
                    if table_name:
                        is_valid, errors = data_validator.validate_data(cdc_data, table_name)
                        if not is_valid:
                            stats['invalid'] += 1
                            stats['errors'].append(f"Data: {errors}")
                            continue
                
                message_handler(cdc_data)
                stats['valid'] += 1
                
            except json.JSONDecodeError as e:
                stats['invalid'] += 1
                stats['errors'].append(f"JSON decode error: {e}")
                logger.warning("Failed to decode message: %s", e)
            except Exception as e:
                stats['invalid'] += 1
                stats['errors'].append(f"Message processing error: {str(e)}")
                logger.error("Error processing message: %s", e, exc_info=True)
                
    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user")
    except Exception as e:
        logger.error("Consumer error: %s", e, exc_info=True)
        raise
    finally:
        consumer.close()
        logger.info("Kafka consumer closed. Stats: %d total, %d valid, %d invalid", stats['total'], stats['valid'], stats['invalid'])
    
    return stats


def get_kafka_bootstrap() -> str:
    kafka_mgr = KafkaConfigManager()
    return kafka_mgr.get_kafka_topics()["kafka_broker"]


def get_target_topics() -> List[str]:
    kafka_mgr = KafkaCDCManager()
    return kafka_mgr.config_mgr.get_kafka_topics()["topics"]


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)-8s | %(message)s')
    
    def sample_handler(cdc_data: Dict) -> None:
        op = cdc_data.get('op', 'unknown')
        table = cdc_data.get('source', {}).get('table', 'unknown')
        print(f"[{op}] {table}")
    
    try:
        bootstrap = get_kafka_bootstrap()
        topics = get_target_topics()
        
        if not topics:
            logger.warning("No topics configured")
            exit(1)
        
        logger.info("Starting CDC consumer with %d topic(s)", len(topics))
        stats = read_cdc_events_from_kafka(
            bootstrap_servers=bootstrap,
            topic_name=topics[0],
            message_handler=sample_handler,
            validate_data=False
        )
        
        logger.info("Consumer finished. Processed %d messages: %d valid, %d invalid", stats['total'], stats['valid'], stats['invalid'])
        if stats['errors']:
            logger.info("First 5 errors: %s", stats['errors'][:5])
            
    except KeyboardInterrupt:
        logger.info("Consumer shutdown requested")
    except Exception as e:
        logger.error("Fatal error: %s", e, exc_info=True)
        exit(1)
