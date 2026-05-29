"""Load and transform GitHub event data for CDC pipeline."""
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode, from_json, get_json_object
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StructField,
    StructType,
    StringType,
)

from config.spark_config import SparkConnect, get_spark_config

USER_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("login", StringType(), True),
])

LABEL_SCHEMA = StructType([
    StructField("name", StringType(), True),
    StructField("color", StringType(), True),
    StructField("url", StringType(), True),
])

COMMIT_SCHEMA = StructType([
    StructField("sha", StringType(), True),
    StructField("author", StructType([
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
    ]), True),
    StructField("message", StringType(), True),
    StructField("distinct", BooleanType(), True),
    StructField("url", StringType(), True),
])

ISSUE_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("number", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("user", USER_SCHEMA, True),
    StructField("labels", ArrayType(LABEL_SCHEMA), True),
    StructField("state", StringType(), True),
    StructField("locked", BooleanType(), True),
    StructField("comments", IntegerType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("closed_at", StringType(), True),
    StructField("url", StringType(), True),
    StructField("html_url", StringType(), True),
    StructField("body", StringType(), True),
])

COMMENT_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("user", USER_SCHEMA, True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True),
    StructField("url", StringType(), True),
    StructField("html_url", StringType(), True),
    StructField("issue_url", StringType(), True),
    StructField("body", StringType(), True),
])

PAYLOAD_SCHEMA = StructType([
    StructField("action", StringType(), True),
    StructField("push_id", StringType(), True),
    StructField("size", IntegerType(), True),
    StructField("distinct_size", IntegerType(), True),
    StructField("ref", StringType(), True),
    StructField("head", StringType(), True),
    StructField("before", StringType(), True),
    StructField("commits", ArrayType(COMMIT_SCHEMA), True),
    StructField("issue", ISSUE_SCHEMA, True),
    StructField("comment", COMMENT_SCHEMA, True),
])

GITHUB_EVENT_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("type", StringType(), True),
    StructField("actor", USER_SCHEMA, True),
    StructField("repo", StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
    ]), True),
    StructField("payload", PAYLOAD_SCHEMA, True),
    StructField("public", BooleanType(), True),
    StructField("created_at", StringType(), True),
])

DETAIL_TABLE_NAMES = {
    "commits": "GITHUB_COMMITS",
    "issues": "GITHUB_ISSUES",
    "issue_comments": "GITHUB_ISSUE_COMMENTS",
    "issue_labels": "GITHUB_ISSUE_LABELS",
}


def create_spark_session(app_name: str = "cdc_github_event_loader") -> SparkConnect:
    """Create Spark session using centralized config."""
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


def load_json_data(
    spark_connect: SparkConnect,
    file_path: str = "data/2015-03-01.json",
) -> DataFrame:
    """Load GitHub Archive JSON Lines data with typed payload fields."""
    raw_df = spark_connect.spark.read.text(file_path)

    return raw_df.select(
        from_json(col("value"), GITHUB_EVENT_SCHEMA).alias("event"),
        get_json_object(col("value"), "$.payload").alias("payload_json"),
    ).select("event.*", "payload_json")


def transform_for_mysql(df: DataFrame) -> DataFrame:
    """Flatten all GitHub events for the base MySQL table."""
    return df.select(
        col("id").alias("event_id"),
        col("type").alias("event_type"),
        col("actor.id").alias("actor_id"),
        col("actor.login").alias("actor_login"),
        col("repo.id").alias("repo_id"),
        col("repo.name").alias("repo_name"),
        col("public").alias("is_public"),
        col("created_at"),
        col("payload_json"),
    )


def transform_event_tables(df: DataFrame) -> Dict[str, DataFrame]:
    """Build detail tables from typed GitHub event payloads."""
    return {
        DETAIL_TABLE_NAMES["commits"]: transform_push_commits(df),
        DETAIL_TABLE_NAMES["issues"]: transform_issues(df),
        DETAIL_TABLE_NAMES["issue_comments"]: transform_issue_comments(df),
        DETAIL_TABLE_NAMES["issue_labels"]: transform_issue_labels(df),
    }


def transform_push_commits(df: DataFrame) -> DataFrame:
    """Explode PushEvent payload.commits into one row per commit."""
    push_df = df.filter(col("type") == "PushEvent")

    return push_df.select(
        col("id").alias("event_id"),
        col("actor.id").alias("actor_id"),
        col("actor.login").alias("actor_login"),
        col("repo.id").alias("repo_id"),
        col("repo.name").alias("repo_name"),
        col("created_at").alias("event_created_at"),
        col("payload.push_id").alias("push_id"),
        col("payload.ref").alias("ref"),
        col("payload.head").alias("head"),
        col("payload.before").alias("before_sha"),
        col("payload.size").alias("push_size"),
        col("payload.distinct_size").alias("distinct_size"),
        explode(col("payload.commits")).alias("commit"),
    ).select(
        "event_id",
        "actor_id",
        "actor_login",
        "repo_id",
        "repo_name",
        "event_created_at",
        "push_id",
        "ref",
        "head",
        "before_sha",
        "push_size",
        "distinct_size",
        col("commit.sha").alias("commit_sha"),
        col("commit.author.name").alias("commit_author_name"),
        col("commit.author.email").alias("commit_author_email"),
        col("commit.message").alias("commit_message"),
        col("commit.distinct").alias("commit_distinct"),
        col("commit.url").alias("commit_url"),
    )


def transform_issues(df: DataFrame) -> DataFrame:
    """Extract IssuesEvent payload.issue into issue rows."""
    issue_df = df.filter(col("type") == "IssuesEvent")

    return issue_df.select(
        col("id").alias("event_id"),
        col("actor.id").alias("actor_id"),
        col("actor.login").alias("actor_login"),
        col("repo.id").alias("repo_id"),
        col("repo.name").alias("repo_name"),
        col("created_at").alias("event_created_at"),
        col("payload.action").alias("action"),
        col("payload.issue.id").alias("issue_id"),
        col("payload.issue.number").alias("issue_number"),
        col("payload.issue.title").alias("issue_title"),
        col("payload.issue.user.id").alias("issue_user_id"),
        col("payload.issue.user.login").alias("issue_user_login"),
        col("payload.issue.state").alias("issue_state"),
        col("payload.issue.locked").alias("issue_locked"),
        col("payload.issue.comments").alias("issue_comments"),
        col("payload.issue.created_at").alias("issue_created_at"),
        col("payload.issue.updated_at").alias("issue_updated_at"),
        col("payload.issue.closed_at").alias("issue_closed_at"),
        col("payload.issue.url").alias("issue_url"),
        col("payload.issue.html_url").alias("issue_html_url"),
        col("payload.issue.body").alias("issue_body"),
    )


def transform_issue_comments(df: DataFrame) -> DataFrame:
    """Extract IssueCommentEvent issue and comment payload fields."""
    comment_df = df.filter(col("type") == "IssueCommentEvent")

    return comment_df.select(
        col("id").alias("event_id"),
        col("actor.id").alias("actor_id"),
        col("actor.login").alias("actor_login"),
        col("repo.id").alias("repo_id"),
        col("repo.name").alias("repo_name"),
        col("created_at").alias("event_created_at"),
        col("payload.action").alias("action"),
        col("payload.issue.id").alias("issue_id"),
        col("payload.issue.number").alias("issue_number"),
        col("payload.issue.title").alias("issue_title"),
        col("payload.issue.state").alias("issue_state"),
        col("payload.comment.id").alias("comment_id"),
        col("payload.comment.user.id").alias("comment_user_id"),
        col("payload.comment.user.login").alias("comment_user_login"),
        col("payload.comment.created_at").alias("comment_created_at"),
        col("payload.comment.updated_at").alias("comment_updated_at"),
        col("payload.comment.url").alias("comment_url"),
        col("payload.comment.html_url").alias("comment_html_url"),
        col("payload.comment.body").alias("comment_body"),
    )


def transform_issue_labels(df: DataFrame) -> DataFrame:
    """Explode payload.issue.labels for issue-related events."""
    issue_events_df = df.filter(col("type").isin("IssuesEvent", "IssueCommentEvent"))

    return issue_events_df.select(
        col("id").alias("event_id"),
        col("type").alias("source_event_type"),
        col("actor.id").alias("actor_id"),
        col("actor.login").alias("actor_login"),
        col("repo.id").alias("repo_id"),
        col("repo.name").alias("repo_name"),
        col("created_at").alias("event_created_at"),
        col("payload.action").alias("action"),
        col("payload.issue.id").alias("issue_id"),
        col("payload.issue.number").alias("issue_number"),
        explode(col("payload.issue.labels")).alias("label"),
    ).select(
        "event_id",
        "source_event_type",
        "actor_id",
        "actor_login",
        "repo_id",
        "repo_name",
        "event_created_at",
        "action",
        "issue_id",
        "issue_number",
        col("label.name").alias("label_name"),
        col("label.color").alias("label_color"),
        col("label.url").alias("label_url"),
    )
