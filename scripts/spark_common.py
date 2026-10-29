"""Shared SparkSession construction for the concurrency demo.

Every writer/validator in this demo builds its session through here so the
exact same S3A + Delta configuration is under test everywhere.
"""

import os

from pyspark.sql import SparkSession

BUCKET = os.environ.get("DEMO_BUCKET", "delta-concurrency-demo")
TABLE_URI = os.environ.get("DEMO_TABLE_URI", f"s3a://{BUCKET}/events")
LOCALSTACK_ENDPOINT = os.environ.get("DEMO_S3_ENDPOINT", "http://localhost:4566")

# Maven coordinates resolved by spark-submit --packages (see run_test.sh /
# Makefile). Kept here as documentation of the pinned dependency matrix:
#   io.delta:delta-spark_4.2_2.13:4.4.1   (Delta Lake 4.4.1 built for Spark 4.2)
#   org.apache.hadoop:hadoop-aws:3.5.0    (brings HADOOP-19256 conditional create)


def build_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        # --- Delta Lake ---
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # Delta 4.x renamed the catalog class (was DeltaSparkSessionCatalog in 3.x).
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # NOTE: no spark.delta.logStore.* override — the default LogStore for
        # s3a:// is io.delta.storage.S3SingleDriverLogStore, which is exactly
        # what the blog post's claim is about.
        # --- S3A against LocalStack ---
        .config("spark.hadoop.fs.s3a.endpoint", LOCALSTACK_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # Keep commit-file writes as a single PUT: this is the operation whose
        # If-None-Match conditional behaviour is under test.
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "array")
        # Retry settings left at hadoop-aws 3.5.0 defaults.
    )
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def environment_report(spark: SparkSession) -> dict:
    """Versions that matter for reproducing the experiment."""
    sc = spark.sparkContext
    jvm = sc._jvm
    hadoop_version = jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    conf = sc._jsc.hadoopConfiguration()
    conditional_create = conf.get("fs.s3a.create.conditional.enabled") or "true (default)"
    logstore_provider = spark.conf.get("spark.delta.logStore.s3a.impl", None)
    if logstore_provider is None:
        # LogStore falls back through spark.delta.logStore.class then the
        # per-scheme default; s3a default is S3SingleDriverLogStore.
        logstore_provider = "io.delta.storage.S3SingleDriverLogStore (default)"
    return {
        "spark_version": sc.version,
        "hadoop_version": hadoop_version,
        "scala_version": jvm.scala.util.Properties.versionNumberString(),
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "fs.s3a.create.conditional.enabled": conditional_create,
        "logStore_s3a": logstore_provider,
    }
