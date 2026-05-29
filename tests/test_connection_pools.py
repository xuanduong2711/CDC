import sys
import types
import unittest
from unittest.mock import patch

fake_pymongo = types.ModuleType("pymongo")
fake_pymongo.MongoClient = object
sys.modules.setdefault("pymongo", fake_pymongo)

fake_mysql = types.ModuleType("mysql")
fake_connector = types.ModuleType("mysql.connector")
fake_pooling = types.SimpleNamespace(MySQLConnectionPool=object)
fake_connector.pooling = fake_pooling
fake_mysql.connector = fake_connector
sys.modules.setdefault("mysql", fake_mysql)
sys.modules.setdefault("mysql.connector", fake_connector)
sys.modules.setdefault("mysql.connector.pooling", fake_pooling)

import databases.mongodb_connect as mongo_module
import databases.mysql_connect as mysql_module
from databases.mongodb_connect import MongoDBConnect, close_global_mongo_client
from databases.mysql_connect import MySQLConnect


class FakeCursor:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self):
        self.closed = False
        self.cursor_obj = FakeCursor()

    def cursor(self):
        return self.cursor_obj

    def is_connected(self):
        return not self.closed

    def close(self):
        self.closed = True


class FakeMySQLPool:
    instances = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.connections = []
        FakeMySQLPool.instances.append(self)

    def get_connection(self):
        connection = FakeConnection()
        self.connections.append(connection)
        return connection


class FakeMongoClient:
    instances = []

    def __init__(self, uri, **kwargs):
        self.uri = uri
        self.kwargs = kwargs
        self.closed = False
        FakeMongoClient.instances.append(self)

    def __getitem__(self, database):
        return {"database": database}

    def close(self):
        self.closed = True


class ConnectionPoolTest(unittest.TestCase):
    def setUp(self):
        mysql_module._connection_pool = None
        mysql_module._pool_signature = None
        mongo_module._global_client = None
        mongo_module._client_signature = None
        FakeMySQLPool.instances = []
        FakeMongoClient.instances = []

    def tearDown(self):
        mysql_module._connection_pool = None
        mysql_module._pool_signature = None
        close_global_mongo_client()

    def test_mysql_uses_single_global_pool(self):
        cfg = {
            "host": "localhost",
            "port": 3306,
            "user": "root",
            "password": "secret",
            "database": "CDC_SQL",
            "pool_name": "cdc_mysql_pool",
            "pool_size": 3,
            "pool_reset_session": True,
        }

        with patch("databases.mysql_connect.pooling.MySQLConnectionPool", FakeMySQLPool):
            first = MySQLConnect.from_config(cfg)
            second = MySQLConnect.from_config(cfg)
            first.connect()
            second.connect()
            first.close()
            second.close()

        self.assertEqual(len(FakeMySQLPool.instances), 1)
        self.assertEqual(FakeMySQLPool.instances[0].kwargs["pool_size"], 3)
        self.assertEqual(len(FakeMySQLPool.instances[0].connections), 2)
        self.assertTrue(all(conn.closed for conn in FakeMySQLPool.instances[0].connections))

    def test_mysql_from_config_parses_string_bool(self):
        connector = MySQLConnect.from_config({
            "host": "localhost",
            "port": 3306,
            "user": "root",
            "password": "secret",
            "database": "CDC_SQL",
            "pool_reset_session": "false",
        })

        self.assertFalse(connector.pool_reset_session)

    def test_mysql_rejects_different_pool_config_after_initialization(self):
        cfg = {
            "host": "localhost",
            "port": 3306,
            "user": "root",
            "password": "secret",
            "database": "CDC_SQL",
        }

        with patch("databases.mysql_connect.pooling.MySQLConnectionPool", FakeMySQLPool):
            MySQLConnect.from_config(cfg).connect()
            other = MySQLConnect.from_config({**cfg, "database": "other"})
            with self.assertRaisesRegex(RuntimeError, "different configuration"):
                other.connect()

    def test_mongodb_reuses_global_client_and_context_close_keeps_pool_open(self):
        with patch("databases.mongodb_connect.MongoClient", FakeMongoClient):
            first = MongoDBConnect("mongodb://localhost:27017", "CDC_SQL", max_pool_size=10)
            second = MongoDBConnect("mongodb://localhost:27017", "CDC_SQL", max_pool_size=10)
            first.connect()
            second.connect()
            first.close()
            second.close()

            self.assertEqual(len(FakeMongoClient.instances), 1)
            self.assertFalse(FakeMongoClient.instances[0].closed)

            close_global_mongo_client()
            self.assertTrue(FakeMongoClient.instances[0].closed)

    def test_mongodb_rejects_different_client_config_after_initialization(self):
        with patch("databases.mongodb_connect.MongoClient", FakeMongoClient):
            MongoDBConnect("mongodb://localhost:27017", "CDC_SQL", max_pool_size=10).connect()
            with self.assertRaisesRegex(RuntimeError, "different configuration"):
                MongoDBConnect("mongodb://localhost:27017", "CDC_SQL", max_pool_size=20).connect()


if __name__ == "__main__":
    unittest.main()
