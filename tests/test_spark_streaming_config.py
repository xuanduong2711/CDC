import importlib
import os
import sys
import types
import unittest
from unittest.mock import patch


fake_pymongo = types.ModuleType("pymongo")
fake_pymongo.DeleteOne = object
fake_pymongo.InsertOne = object
fake_pymongo.UpdateOne = object
sys.modules.setdefault("pymongo", fake_pymongo)

fake_pyspark = types.ModuleType("pyspark")
fake_pyspark_sql = types.ModuleType("pyspark.sql")
fake_pyspark_sql.DataFrame = object
fake_pyspark_sql.SparkSession = object
fake_pyspark_functions = types.ModuleType("pyspark.sql.functions")
fake_pyspark_functions.col = lambda name: name
fake_pyspark_functions.from_json = lambda value, schema: value
fake_pyspark_functions.get_json_object = lambda value, path: value
fake_pyspark_types = types.ModuleType("pyspark.sql.types")
fake_pyspark_types.StructType = object
sys.modules.setdefault("pyspark", fake_pyspark)
sys.modules.setdefault("pyspark.sql", fake_pyspark_sql)
sys.modules.setdefault("pyspark.sql.functions", fake_pyspark_functions)
sys.modules.setdefault("pyspark.sql.types", fake_pyspark_types)

from src.spark import spark_read_kafka
from src.spark.spark_read_kafka import SparkCDCProcessor

spark_read_kafka.logger.disabled = True


class FakeBulkResult:
    inserted_count = 0
    modified_count = 0
    deleted_count = 0
    upserted_ids = {}


class FailingCollection:
    def bulk_write(self, operations, ordered=False):
        raise RuntimeError("mongo down")


def _load_stream_processor():
    with patch("logging.basicConfig"):
        return importlib.import_module("src.spark.stream_processor")


class SparkStreamingConfigTest(unittest.TestCase):
    def test_checkpoint_resolution_prefers_check_point_location(self):
        env = {
            "CHECKPOINT_LOCATION": "data/checkpoints/replay",
            "KAFKA_CHECKPOINT_LOCATION": "data/checkpoints/old",
        }
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(
                spark_read_kafka._resolve_checkpoint_location(),
                "data/checkpoints/replay",
            )

    def test_starting_offsets_defaults_to_earliest_and_accepts_override(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(spark_read_kafka._resolve_starting_offsets(), "earliest")

        with patch.dict(os.environ, {"KAFKA_STARTING_OFFSETS": "latest"}, clear=True):
            self.assertEqual(spark_read_kafka._resolve_starting_offsets(), "latest")

    def test_bulk_write_failure_is_reported_after_retries(self):
        with patch.object(spark_read_kafka, "MAX_RETRIES", 2), patch.object(
            spark_read_kafka.time, "sleep"
        ):
            result = spark_read_kafka._bulk_write_with_retry(
                FailingCollection(), [object()], ordered=True
            )

        self.assertFalse(result["success"])
        self.assertEqual(result["count"], 1)
        self.assertIn("mongo down", result["error"])

    def test_missing_mongodb_config_raises_before_processing(self):
        processor = SparkCDCProcessor.__new__(SparkCDCProcessor)
        processor.mongodb_config = {"uri": "", "database": "CDC_SQL"}

        with self.assertRaisesRegex(ValueError, "MongoDB config missing"):
            processor._process_partition(iter(()), batch_id=1)

    def test_bulk_write_failure_raises_to_prevent_checkpoint_commit(self):
        processor = SparkCDCProcessor.__new__(SparkCDCProcessor)
        processor.mongodb_config = {
            "uri": "mongodb://localhost:27017",
            "database": "CDC_SQL",
            "max_pool_size": 100,
            "min_pool_size": 0,
            "server_selection_timeout_ms": 100,
        }
        processor.enable_dlq = False
        processor.stats = {
            "inserted": 0,
            "updated": 0,
            "deleted": 0,
            "skipped": 0,
            "errors": 0,
        }

        row = types.SimpleNamespace(
            after_json='{"id": 1}',
            before_json=None,
            after={"id": 1},
            before=None,
            op="c",
            topic="dbserver1.CDC_SQL.USERS",
            timestamp="2026-05-30T00:00:00",
        )

        class FakeDB(dict):
            def __getitem__(self, name):
                return FailingCollection()

        class FakeMongo:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def connect(self):
                return object(), FakeDB()

            def close(self):
                pass

        fake_mongo_module = types.ModuleType("databases.mongodb_connect")
        fake_mongo_module.MongoDBConnect = FakeMongo

        fake_pymongo_module = types.ModuleType("pymongo")
        fake_pymongo_module.DeleteOne = lambda *args, **kwargs: ("delete", args, kwargs)
        fake_pymongo_module.InsertOne = lambda *args, **kwargs: ("insert", args, kwargs)
        fake_pymongo_module.UpdateOne = lambda *args, **kwargs: ("update", args, kwargs)

        with patch.dict(
            sys.modules,
            {
                "databases.mongodb_connect": fake_mongo_module,
                "pymongo": fake_pymongo_module,
            },
        ), patch.object(spark_read_kafka, "MAX_RETRIES", 1):
            with self.assertRaisesRegex(RuntimeError, "MongoDB bulk write failed"):
                processor._process_partition(iter([row]), batch_id=2)

    def test_stream_processor_rejects_missing_java_runtime(self):
        stream_processor = _load_stream_processor()

        with patch.dict(os.environ, {}, clear=True), patch.object(
            stream_processor.shutil, "which", return_value=None
        ):
            with self.assertRaisesRegex(RuntimeError, "PySpark requires Java"):
                stream_processor._validate_java_runtime()

    def test_stream_processor_accepts_java_home(self):
        stream_processor = _load_stream_processor()

        with patch.dict(os.environ, {"JAVA_HOME": "/opt/jdk"}, clear=True), patch.object(
            stream_processor.shutil, "which", return_value=None
        ):
            stream_processor._validate_java_runtime()

    def test_stream_processor_rejects_missing_mongodb_target(self):
        stream_processor = _load_stream_processor()

        with self.assertRaisesRegex(ValueError, "MongoDB URI and database are required"):
            stream_processor._validate_mongodb_target({"uri": "", "database": "CDC_SQL"})

    def test_stream_processor_pings_mongodb_before_stream_start(self):
        stream_processor = _load_stream_processor()
        calls = []

        class FakeAdmin:
            def command(self, command):
                calls.append(command)

        class FakeClient:
            admin = FakeAdmin()

        class FakeMongo:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def connect(self):
                return FakeClient(), object()

            def close(self):
                calls.append("close")

        fake_mongo_module = types.ModuleType("databases.mongodb_connect")
        fake_mongo_module.MongoDBConnect = FakeMongo

        cfg = {
            "uri": "mongodb://localhost:27017",
            "database": "CDC_SQL",
            "max_pool_size": 100,
            "min_pool_size": 0,
            "server_selection_timeout_ms": 100,
        }

        with patch.dict(sys.modules, {"databases.mongodb_connect": fake_mongo_module}):
            stream_processor._validate_mongodb_target(cfg)

        self.assertEqual(calls, ["ping", "close"])


if __name__ == "__main__":
    unittest.main()
