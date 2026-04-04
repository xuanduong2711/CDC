"""MongoDB data writer using Spark MongoDB Connector"""
from pyspark.sql import SparkSession, DataFrame
from typing import Dict


class SparkWriteMongoDB:

    def __init__(self, spark: SparkSession, mongodb_config: Dict):
        required_keys = ['uri', 'database']
        for key in required_keys:
            if key not in mongodb_config:
                raise ValueError(f"Missing required key '{key}' in mongodb_config")
        self.spark = spark
        self.mongodb_config = mongodb_config

    def spark_write_mongodb(
        self,
        df: DataFrame,

        database: str,
        uri: str,
        collection: str,
        mode: str = "overwrite"
    ):
        try:
            df.write.format("mongodb") \
                .option("database", database) \
                .option("uri", uri) \
                .option("collection", collection) \
                .mode(mode) \
                .save()
            print(f"Successfully wrote {df.count()} documents to MongoDB: {database}.{collection}")
        except Exception as e:
            print(f"Error writing to MongoDB {database}.{collection}: {str(e)}")
            raise