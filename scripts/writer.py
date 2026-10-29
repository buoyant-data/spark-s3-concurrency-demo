"""Single-writer process for the concurrency demo.

Each invocation is one OS process (one spark-submit, one JVM driver) that
performs APPENDS small append transactions to the shared Delta table,
printing one JSON event line per append so the harness can tally conflicts
and failures.

Usage (via run_test.sh / spark-submit):
    writer.py --writer-id N --appends M --rows-per-append R \
        [--table s3a://...] [--conf key=value ...]
"""

import argparse
import json
import sys
import time
import traceback

from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from spark_common import TABLE_URI, build_spark, environment_report  # noqa: E402


def emit(event: dict) -> None:
    print("EVENT " + json.dumps(event), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--writer-id", type=int, required=True)
    parser.add_argument("--appends", type=int, required=True)
    parser.add_argument("--rows-per-append", type=int, required=True)
    parser.add_argument("--table", default=TABLE_URI)
    parser.add_argument("--conf", action="append", default=[],
                        help="extra spark config key=value (repeatable)")
    args = parser.parse_args()

    extra = dict(kv.split("=", 1) for kv in args.conf)
    spark = build_spark(f"writer-{args.writer_id}", extra)

    if args.writer_id == 0:
        for k, v in environment_report(spark).items():
            emit({"event": "environment", "key": k, "value": str(v)})

    failures = 0
    for seq in range(args.appends):
        # Data generated entirely JVM-side (spark.range) so no Python worker
        # behaviour is involved in the write path.
        df = (
            spark.range(0, args.rows_per_append)
            .select(
                F.lit(args.writer_id).cast("int").alias("writer_id"),
                F.lit(seq).cast("int").alias("append_seq"),
                F.col("id").alias("row_seq"),
                F.current_timestamp().alias("ts"),
            )
        )
        started = time.monotonic()
        try:
            df.write.format("delta").mode("append").save(args.table)
            emit({
                "event": "append_ok",
                "writer": args.writer_id,
                "seq": seq,
                "elapsed_s": round(time.monotonic() - started, 3),
            })
        except Exception as exc:  # noqa: BLE001 - we want the failure recorded, then to keep going
            failures += 1
            # Walk the cause chain: the interesting classes (e.g.
            # java.nio.file.FileAlreadyExistsException from a retriable
            # commit conflict vs org.apache.hadoop.fs.s3a.RemoteFileChangedException
            # from a failed conditional PUT) are usually nested.
            classes = []
            seen = exc
            depth = 0
            while seen is not None and depth < 12:
                classes.append(type(seen).__name__)
                seen = getattr(seen, "__cause__", None) or getattr(seen, "__context__", None)
                depth += 1
            msg = str(exc)
            # Py4J exceptions embed the JVM stack in the message; pull the
            # JVM exception class names out of it as well.
            jvm_classes = sorted({
                part.split(":", 1)[0].strip().split(".")[-1] + "|" + part.split(":", 1)[0].strip()
                for part in msg.split("\n")
                if part.startswith(("org.apache.", "java.", "io.delta.", "com.amazonaws."))
            } | set()) if msg else []
            emit({
                "event": "append_failed",
                "writer": args.writer_id,
                "seq": seq,
                "elapsed_s": round(time.monotonic() - started, 3),
                "python_cause_chain": classes,
                "jvm_exception_classes": jvm_classes,
                "error_head": msg.split("\n")[0][:400] if msg else "",
            })
            traceback.print_exc()

    emit({
        "event": "writer_done",
        "writer": args.writer_id,
        "appends_attempted": args.appends,
        "appends_failed": failures,
    })
    spark.stop()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
