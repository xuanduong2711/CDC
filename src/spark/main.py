"""CDC Pipeline Main Entry Point"""
import os
import sys
import signal
import time
import logging
from datetime import datetime

LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(f"{LOG_DIR}/cdc_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


def run_pipeline():
    from config.spark_config import get_spark_config
    from config.kafka_config import KafkaConfigManager
    
    db_config = get_spark_config()
    kafka_mgr = KafkaConfigManager()
    
    mysql_cfg = db_config["mysql"]
    mongo_cfg = db_config["mongodb"]
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS") or kafka_mgr.get_kafka_topics().get("kafka_broker")
    
    env_topics = os.getenv("KAFKA_TOPICS")
    topics = [t.strip() for t in env_topics.split(",") if t.strip()] if env_topics else kafka_mgr.get_kafka_topics().get("topics", [])
    
    logger.info("=" * 50)
    logger.info("CDC Pipeline Starting")
    logger.info("Bootstrap: %s", bootstrap)
    logger.info("Topics: %s", topics)
    logger.info("=" * 50)
    
    setup_databases(mysql_cfg, mongo_cfg)
    load_data(mysql_cfg)
    setup_kafka()
    start_spark_streaming(mongo_cfg, bootstrap, topics)
    
    logger.info("CDC Pipeline running - PID: %d", os.getpid())


def setup_databases(mysql_cfg, mongo_cfg):
    from databases.mongodb_connect import MongoDBConect
    from databases.mysql_connect import MySQLConnect
    from databases.schema_manager import create_mysql_schema
    
    logger.info("Setting up databases...")
    
    with MySQLConnect(mysql_cfg["host"], mysql_cfg["port"], mysql_cfg["user"], mysql_cfg["password"], mysql_cfg["database"]) as db:
        create_mysql_schema(db.connection, db.cursor)
    
    with MongoDBConect(mongo_cfg["uri"], mongo_cfg["database"]) as mongo:
        mongo.connect()
    
    logger.info("Databases ready")


def load_data(mysql_cfg):
    from src.spark.spark_transformation import create_spark_session, load_json_data, transform_for_mysql
    from src.spark.spark_write_mysql import SparkWriteMySql
    
    logger.info("Loading data to MySQL...")
    
    spark = create_spark_session()
    df = load_json_data(spark)
    df_mysql = transform_for_mysql(df)
    
    writer = SparkWriteMySql(spark.spark, mysql_cfg)
    writer.write_to_mysql(df_mysql, "USERS", mode="overwrite")
    
    logger.info("Data loaded")


def setup_kafka():
    from src.kafka.kafka_create_topic import setup_kafka_cdc, healthcheck
    
    logger.info("Setting up Kafka CDC...")
    setup_kafka_cdc()
    logger.info("Kafka health: %s", healthcheck())


def start_spark_streaming(mongo_cfg, bootstrap, topics):
    from src.spark.spark_read_kafka import spark_run_cdc
    
    logger.info("Starting Spark CDC streaming...")
    processor = spark_run_cdc(mongodb_config=mongo_cfg, kafka_bootstrap=bootstrap, topics=topics)
    logger.info("Spark CDC streaming started")
    
    return processor


def main():
    running = {"value": True}
    
    def handler(sig, frame):
        logger.info("Shutting down...")
        running["value"] = False
        sys.exit(0)
    
    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)
    
    try:
        run_pipeline()
        while running["value"]:
            time.sleep(1)
    except Exception as e:
        logger.error("Error: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
