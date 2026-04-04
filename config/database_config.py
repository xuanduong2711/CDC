from dotenv import load_dotenv
import os
from dataclasses import dataclass

@dataclass
class MySQLConfig:
    host: str
    user: str
    password: str
    database: str
    port: int

@dataclass
class MongoDBConfig:
    uri: str
    database: str

def get_database_config():
    load_dotenv()

    mysql_host = os.getenv("MYSQL_HOST")
    mysql_port_str = os.getenv("MYSQL_PORT")
    mysql_user = os.getenv("MYSQL_USER")
    mysql_password = os.getenv("MYSQL_PASSWORD")
    mysql_database = os.getenv("MYSQL_DATABASE")
    mongo_uri = os.getenv("MONGO_URI")
    mongo_database = os.getenv("MONGO_DATABASE")

    required_vars = {
        "MYSQL_HOST": mysql_host,
        "MYSQL_PORT": mysql_port_str,
        "MYSQL_USER": mysql_user,
        "MYSQL_PASSWORD": mysql_password,
        "MYSQL_DATABASE": mysql_database,
        "MONGO_URI": mongo_uri,
        "MONGO_DATABASE": mongo_database
    }

    missing_vars = [key for key, value in required_vars.items() if value is None]
    if missing_vars:
        raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

    try:
        mysql_port = int(mysql_port_str)
    except ValueError:
        raise ValueError("MYSQL_PORT must be a valid integer")

    config = {
        "mysql": MySQLConfig(
            host=mysql_host,
            port=mysql_port,
            user=mysql_user,
            password=mysql_password,
            database=mysql_database
        ),
        "mongodb": MongoDBConfig(
            uri=mongo_uri,
            database=mongo_database
        ),
    }

    return config
