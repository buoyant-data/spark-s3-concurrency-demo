"""Create a fresh Delta table for a test run.

Deletes any previous table at the target URI (data files and _delta_log)
and writes an empty initial commit so every run starts from version 0.
"""

import sys

from pyspark.sql import types as T

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from spark_common import TABLE_URI, build_spark, environment_report  # noqa: E402


def main() -> int:
    table = sys.argv[1] if len(sys.argv) > 1 else TABLE_URI
    spark = build_spark("setup-table")

    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(table)
    fs = path.getFileSystem(conf)
    if fs.exists(path):
        fs.delete(path, True)
        print(f"deleted previous table at {table}")

    schema = T.StructType([
        T.StructField("writer_id", T.IntegerType(), False),
        T.StructField("append_seq", T.IntegerType(), False),
        T.StructField("row_seq", T.LongType(), False),
        T.StructField("ts", T.TimestampType(), True),
    ])
    empty = spark.createDataFrame([], schema)
    empty.write.format("delta").save(table)

    for k, v in environment_report(spark).items():
        print(f"ENV {k} = {v}")
    print(f"table ready at {table} (version 0)")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
