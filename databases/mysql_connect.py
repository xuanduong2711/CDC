"""MySQL connection helper backed by a process-wide connection pool."""
import logging
from threading import Lock
from typing import Any, Dict, Optional, Tuple

from mysql.connector import pooling

logger = logging.getLogger(__name__)

_pool_lock = Lock()
_connection_pool: Optional[pooling.MySQLConnectionPool] = None
_pool_signature: Optional[Tuple[Any, ...]] = None


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
    return bool(value)


class MySQLConnect:
    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
        pool_name: str = "cdc_mysql_pool",
        pool_size: int = 5,
        pool_reset_session: bool = True,
    ) -> None:
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.pool_name = pool_name
        self.pool_size = pool_size
        self.pool_reset_session = pool_reset_session
        self.config = {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "database": self.database,
        }
        self.connection = None
        self.cursor = None

    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "MySQLConnect":
        """Create instance from a config dict or dataclass asdict output."""
        return cls(
            host=config.get("host"),
            port=config.get("port"),
            user=config.get("user"),
            password=config.get("password"),
            database=config.get("database"),
            pool_name=config.get("pool_name", "cdc_mysql_pool"),
            pool_size=int(config.get("pool_size", 5)),
            pool_reset_session=_to_bool(config.get("pool_reset_session", True)),
        )

    def _pool_signature(self) -> Tuple[Any, ...]:
        return (
            self.host,
            self.port,
            self.user,
            self.database,
            self.password,
            self.pool_name,
            self.pool_size,
            self.pool_reset_session,
        )

    def _get_pool(self) -> pooling.MySQLConnectionPool:
        global _connection_pool, _pool_signature

        signature = self._pool_signature()
        with _pool_lock:
            if _connection_pool is None:
                _connection_pool = pooling.MySQLConnectionPool(
                    pool_name=self.pool_name,
                    pool_size=self.pool_size,
                    pool_reset_session=self.pool_reset_session,
                    **self.config,
                )
                _pool_signature = signature
                logger.info(
                    "Created MySQL connection pool '%s' for %s:%s/%s",
                    self.pool_name,
                    self.host,
                    self.port,
                    self.database,
                )
            elif _pool_signature != signature:
                raise RuntimeError(
                    "MySQL connection pool already initialized with a different configuration"
                )

            return _connection_pool

    def connect(self):
        pool = self._get_pool()
        self.connection = pool.get_connection()
        self.cursor = self.connection.cursor()
        logger.info("MySQL pooled connection acquired for %s", self.database)
        return self.connection, self.cursor

    def close(self) -> None:
        if self.cursor:
            self.cursor.close()
            self.cursor = None

        if self.connection:
            self.connection.close()
            logger.debug("MySQL pooled connection returned")
        self.connection = None

    def __enter__(self) -> "MySQLConnect":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
