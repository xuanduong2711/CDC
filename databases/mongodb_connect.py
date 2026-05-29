"""MongoDB connection helper backed by a process-wide MongoClient."""
import logging
from threading import Lock
from typing import Optional, Tuple

from pymongo import MongoClient

logger = logging.getLogger(__name__)

_client_lock = Lock()
_global_client: Optional[MongoClient] = None
_client_signature: Optional[Tuple[str, int, int, int]] = None


class MongoDBConnect:
    def __init__(
        self,
        uri: str,
        database: str,
        max_pool_size: int = 100,
        min_pool_size: int = 0,
        server_selection_timeout_ms: int = 5000,
    ) -> None:
        self.uri = uri
        self.database = database
        self.max_pool_size = max_pool_size
        self.min_pool_size = min_pool_size
        self.server_selection_timeout_ms = server_selection_timeout_ms
        self.client = None
        self.db = None

    def _client_signature(self) -> Tuple[str, int, int, int]:
        return (
            self.uri,
            self.max_pool_size,
            self.min_pool_size,
            self.server_selection_timeout_ms,
        )

    def _get_client(self) -> MongoClient:
        global _global_client, _client_signature

        signature = self._client_signature()
        with _client_lock:
            if _global_client is None:
                _global_client = MongoClient(
                    self.uri,
                    maxPoolSize=self.max_pool_size,
                    minPoolSize=self.min_pool_size,
                    serverSelectionTimeoutMS=self.server_selection_timeout_ms,
                )
                _client_signature = signature
                logger.info("Created MongoDB client for database %s", self.database)
            elif _client_signature != signature:
                raise RuntimeError(
                    "MongoDB client already initialized with a different configuration"
                )

            return _global_client

    def connect(self):
        self.client = self._get_client()
        self.db = self.client[self.database]
        logger.info("MongoDB database handle acquired for %s", self.database)
        return self.client, self.db

    def close(self) -> None:
        self.db = None
        self.client = None
        logger.debug("MongoDB context released; global client remains open")

    def __enter__(self) -> "MongoDBConnect":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()


def close_global_mongo_client() -> None:
    global _global_client, _client_signature

    with _client_lock:
        if _global_client is not None:
            _global_client.close()
            logger.debug("MongoDB global client closed")
        _global_client = None
        _client_signature = None
