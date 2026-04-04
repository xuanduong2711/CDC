"""MySQL data writer using Spark JDBC"""
from typing import Dict
from pyspark.sql import SparkSession, DataFrame


class SparkWriteMySql:
    """Write Spark DataFrame to MySQL using JDBC"""

    def __init__(self, spark: SparkSession, mysql_config: Dict):
        self.spark = spark
        self.mysql_config = mysql_config
        self.jdbc_url = (
            f"jdbc:mysql://{mysql_config['host']}:{mysql_config['port']}/{mysql_config['database']}"
            "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Ho_Chi_Minh"
        )


    def write_to_mysql(self, df: DataFrame, table: str, mode: str = "overwrite"):

        try:
            df.write.format("jdbc") \
                .option("url", self.jdbc_url) \
                .option("dbtable", table) \
                .option("driver", "com.mysql.cj.jdbc.Driver") \
                .option("user", self.mysql_config["user"]) \
                .option("password", self.mysql_config["password"]) \
                .option("batchsize", "10000") \
                .mode(mode) \
                .save()
            print(f"✓ Successfully wrote {df.count()} rows to MySQL table: {table}")
        except Exception as e:
            print(f"✗ Error writing to MySQL table {table}: {str(e)}")
            raise