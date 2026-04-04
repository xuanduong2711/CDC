from mysql.connector import Error
import mysql.connector
import logging

logger = logging.getLogger(__name__)

class MySQLConnect:
    def __init__(self, host, port, user, password, database):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.config = {
            'host' : self.host,
            'port' : self.port,
            'user' : self.user,
            'password' : self.password,
            'database' : self.database
        }
        self.connection = None
        self.cursor = None

    @classmethod
    def from_config(cls, config: dict):
        """Create instance from config dict with keys: host, port, user, password, database"""
        return cls(
            host=config.get('host'),
            port=config.get('port'),
            user=config.get('user'),
            password=config.get('password'),
            database=config.get('database')
        )

    def connect(self):
        self.connection = mysql.connector.connect(**self.config)
        self.cursor = self.connection.cursor()
        logger.info('MySQL connected to %s', self.database)
        return self.connection, self.cursor
    
    def close(self):
        if self.cursor:
            self.cursor.close()

        if self.connection and self.connection.is_connected():
            self.connection.close()
            logger.debug('MySQL connection closed')

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
