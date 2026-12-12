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
#   io.delta:delta-spark_4.2_2.13:4.5.0   (Delta Lake 4.5.0 built for Spark 4.2)
#   org.apache.hadoop:hadoop-aws:3.5.0    (brings HADOOP-19256 conditional create)

# --- S3A create() properties under test -------------------------------------
# Controlled experiment (follow-up to the baseline runs): do these two
# hadoop-aws 3.5.0 properties change the multi-driver commit-safety outcome?
#
#   fs.s3a.create.conditional.enabled=true
#       Gates S3A's If-None-Match conditional create (HADOOP-19256). Already
#       the hadoop-aws 3.5.0 default; set explicitly so the experiment is
#       intentional and self-documenting.
#   fs.s3a.create.performance=true
#       Default false. Skips the overwrite exists() pre-check and relies on
#       S3 conditional create, so the atomicity check happens at completion
#       (the write itself is the check), eliminating the probe-then-write
#       race window for create() calls.
#
# Delta 4.4.1 hypothesis (historical): the baseline failure is on the rename() commit path,
# which NEITHER property touches (S3A rename is copy+delete; its destination
# check is not atomic with the copy) — so these properties are expected to
# have no effect on commit safety. This experiment verifies that empirically.
#
# Toggle: DEMO_S3A_CREATE_PROPS=0 (or false/off) runs WITHOUT both
# properties, reproducing the baseline configuration exactly.
S3A_CREATE_PROPS_ENABLED = os.environ.get("DEMO_S3A_CREATE_PROPS", "1").lower() not in (
    "0",
    "false",
    "off",
)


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
        # NOTE: no spark.delta.logStore.* override. On Delta 4.5.0 the default
        # LogStore for s3a:// is io.delta.storage.S3LogStore (native S3
        # conditional writes) while fs.s3a.create.conditional.enabled is true.
        # The writer logs record the store actually selected per run.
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
    if S3A_CREATE_PROPS_ENABLED:
        # The two properties under test (see the block at module level). Set
        # here in the builder so they reach every driver/executor Hadoop
        # Configuration in this demo regardless of --conf passthrough.
        builder = (
            builder.config("spark.hadoop.fs.s3a.create.conditional.enabled", "true")
            .config("spark.hadoop.fs.s3a.create.performance", "true")
        )
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def active_logstore_class(spark: SparkSession, table_uri: str = TABLE_URI) -> str:
    """Ask Delta which LogStore implementation it resolves for this session.

    Delta 4.5.0 picks S3LogStore (native conditional writes) or
    S3SingleDriverLogStore depending on the S3A create configuration, so the
    report must record the class actually selected, not an assumed default.
    """
    try:
        jvm = spark.sparkContext._jvm
        store = jvm.org.apache.spark.sql.delta.storage.LogStore.apply(spark._jsparkSession)
        name = store.getClass().getName()
        if name.endswith("DelegatingLogStore"):
            # Resolve the concrete store Delta will use for this table's scheme.
            path = jvm.org.apache.hadoop.fs.Path(table_uri)
            name = store.getDelegate(path, spark._jsc.hadoopConfiguration()).getClass().getName()
        return name
    except Exception as exc:  # report, don't abort the run
        return f"unresolved ({type(exc).__name__}: {exc})"


def environment_report(spark: SparkSession) -> dict:
    """Versions that matter for reproducing the experiment."""
    sc = spark.sparkContext
    jvm = sc._jvm
    hadoop_version = jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    conf = sc._jsc.hadoopConfiguration()
    conditional_create = conf.get("fs.s3a.create.conditional.enabled") or "true (default)"
    create_performance = conf.get("fs.s3a.create.performance") or "false (default)"
    logstore_provider = active_logstore_class(spark)
    return {
        "spark_version": sc.version,
        "hadoop_version": hadoop_version,
        "scala_version": jvm.scala.util.Properties.versionNumberString(),
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "s3a_create_props_enabled": S3A_CREATE_PROPS_ENABLED,
        "fs.s3a.create.conditional.enabled": conditional_create,
        "fs.s3a.create.performance": create_performance,
        "logStore_s3a": logstore_provider,
    }
