import os
import unittest
from unittest.mock import patch

from config.database_config import get_database_config


BASE_ENV = {
    "MYSQL_HOST": "localhost",
    "MYSQL_PORT": "3306",
    "MYSQL_USER": "root",
    "MYSQL_PASSWORD": "secret",
    "MYSQL_DATABASE": "CDC_SQL",
    "MONGO_URI": "mongodb://localhost:27017",
    "MONGO_DATABASE": "CDC_SQL",
}


class DatabaseConfigTest(unittest.TestCase):
    def test_loads_required_env_and_pool_settings(self):
        env = {
            **BASE_ENV,
            "MYSQL_POOL_NAME": "custom_pool",
            "MYSQL_POOL_SIZE": "7",
            "MYSQL_POOL_RESET_SESSION": "false",
            "MONGO_MAX_POOL_SIZE": "50",
            "MONGO_MIN_POOL_SIZE": "2",
            "MONGO_SERVER_SELECTION_TIMEOUT_MS": "3000",
        }

        with patch.dict(os.environ, env, clear=True), patch("config.database_config.load_dotenv"):
            cfg = get_database_config()

        self.assertEqual(cfg["mysql"].pool_name, "custom_pool")
        self.assertEqual(cfg["mysql"].pool_size, 7)
        self.assertFalse(cfg["mysql"].pool_reset_session)
        self.assertEqual(cfg["mongodb"].max_pool_size, 50)
        self.assertEqual(cfg["mongodb"].min_pool_size, 2)
        self.assertEqual(cfg["mongodb"].server_selection_timeout_ms, 3000)

    def test_missing_required_env_names_only_the_missing_key(self):
        env = dict(BASE_ENV)
        env.pop("MYSQL_PASSWORD")

        with patch.dict(os.environ, env, clear=True), patch("config.database_config.load_dotenv"):
            with self.assertRaisesRegex(ValueError, "MYSQL_PASSWORD"):
                get_database_config()

    def test_invalid_integer_env_raises_clear_error(self):
        env = {**BASE_ENV, "MYSQL_POOL_SIZE": "many"}

        with patch.dict(os.environ, env, clear=True), patch("config.database_config.load_dotenv"):
            with self.assertRaisesRegex(ValueError, "MYSQL_POOL_SIZE must be a valid integer"):
                get_database_config()


if __name__ == "__main__":
    unittest.main()
