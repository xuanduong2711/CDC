"""Load data from JSON file for CDC pipeline"""
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
from pyspark.sql.functions import array_join, col
from config.spark_config import SparkConnect, get_spark_config


def create_spark_session(app_name: str = "cdc_movie_loader") -> SparkConnect:
    """Create Spark session using centralized config"""
    db_config = get_spark_config()
    
    return SparkConnect(
        app_name=app_name,
        master_url="local[*]",
        executor_memory="2g",
        executor_cores=1,
        driver_memory="1g",
        num_executors=1,
        jar_packages=db_config["jars"],
        spark_conf=db_config["spark_conf"],
        log_level="ERROR"
    )


def load_json_data(spark_connect: SparkConnect, file_path: str = "data/cgv_movies.json"):
    """Load JSON data with CDC schema"""
    schema = StructType([
        StructField("theater", StringType(), True),
        StructField("name_movie", StringType(), True),
        StructField("date", StringType(), True),
        StructField("times", ArrayType(StringType(), True), True)
    ])
    
    return spark_connect.spark.read \
        .schema(schema) \
        .option("multiline", "true") \
        .json(file_path)


def transform_for_mysql(df):
    """Transform array times to string for MySQL"""
    return df.withColumn("times", array_join(col("times"), ","))
