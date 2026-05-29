"""Database configuration loaded from environment variables."""
import os
from dataclasses import dataclass
from typing import Dict

from dotenv import load_dotenv


@dataclass(frozen=True)
class MySQLConfig:
    host: str
    user: str
    password: str
    database: str
    port: int
    pool_name: str
    pool_size: int
    pool_reset_session: bool


@dataclass(frozen=True)
class MongoDBConfig:
    uri: str
    database: str
    max_pool_size: int
    min_pool_size: int
    server_selection_timeout_ms: int


def _get_required_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or value == "":
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _get_int_env(name: str, default: str | None = None) -> int:
    raw_value = os.getenv(name, default)
    if raw_value is None or raw_value == "":
        raise ValueError(f"Missing required environment variable: {name}")
    try:
        return int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a valid integer") from exc


def _get_bool_env(name: str, default: str = "true") -> bool:
    value = os.getenv(name, default).strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean value")


def _get_mongo_uri() -> str:
    return (
        os.getenv("MONGO_URI")
        or os.getenv("MONGODB_URI")
        or _get_required_env("MONGO_URI")
    )


def _get_mongo_database() -> str:
    return (
        os.getenv("MONGO_DATABASE")
        or os.getenv("MONGODB_DATABASE")
        or _get_required_env("MONGO_DATABASE")
    )


def get_database_config() -> Dict[str, MySQLConfig | MongoDBConfig]:
    load_dotenv()

    return {
        "mysql": MySQLConfig(
            host=_get_required_env("MYSQL_HOST"),
            port=_get_int_env("MYSQL_PORT"),
            user=_get_required_env("MYSQL_USER"),
            password=_get_required_env("MYSQL_PASSWORD"),
            database=_get_required_env("MYSQL_DATABASE"),
            pool_name=os.getenv("MYSQL_POOL_NAME", "cdc_mysql_pool"),
            pool_size=_get_int_env("MYSQL_POOL_SIZE", "5"),
            pool_reset_session=_get_bool_env("MYSQL_POOL_RESET_SESSION", "true"),
        ),
        "mongodb": MongoDBConfig(
            uri=_get_mongo_uri(),
            database=_get_mongo_database(),
            max_pool_size=_get_int_env("MONGO_MAX_POOL_SIZE", "100"),
            min_pool_size=_get_int_env("MONGO_MIN_POOL_SIZE", "0"),
            server_selection_timeout_ms=_get_int_env(
                "MONGO_SERVER_SELECTION_TIMEOUT_MS",
                "5000",
            ),
        ),
    }
