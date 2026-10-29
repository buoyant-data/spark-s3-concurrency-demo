"""Post-run validation for the concurrency demo.

Checks, each printed as PASS/FAIL and collected into a JSON summary:

 1. ROW COUNT     — table row count == rows committed by successful appends.
 2. COMPLETENESS  — every successful (writer_id, append_seq) appears exactly
                    once with exactly rows_per_append rows (no lost commits).
 3. NO DUPLICATES — (writer_id, append_seq, row_seq) is unique.
 4. LOG INTEGRITY — _delta_log commit files are sequential 0..N with no gaps.
 5. READABLE      — the table scans without errors.

Usage:
    validate.py --table s3a://... --appends M --rows-per-append R \
        --reports <dir-of-writer-logs> [--expected-extra-commits 0]
"""

import argparse
import glob
import json
import re
import sys

from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from spark_common import TABLE_URI, build_spark  # noqa: E402

EVENT_RE = re.compile(r"^EVENT (.*)$")
COMMIT_RE = re.compile(r"^(\d{20})\.json$")


def load_writer_events(report_dir: str) -> list[dict]:
    events = []
    for path in sorted(glob.glob(f"{report_dir}/writer-*.log")):
        with open(path, errors="replace") as fh:
            for line in fh:
                m = EVENT_RE.match(line.strip())
                if m:
                    try:
                        events.append(json.loads(m.group(1)))
                    except json.JSONDecodeError:
                        pass
    return events


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default=TABLE_URI)
    parser.add_argument("--appends", type=int, required=True)
    parser.add_argument("--rows-per-append", type=int, required=True)
    parser.add_argument("--reports", required=True)
    args = parser.parse_args()

    spark = build_spark("validate")
    events = load_writer_events(args.reports)
    ok_appends = sorted(
        (e["writer"], e["seq"]) for e in events if e["event"] == "append_ok"
    )
    failed_appends = [
        e for e in events if e["event"] == "append_failed"
    ]
    expected_rows = len(ok_appends) * args.rows_per_append
    expected_commits = 1 + len(ok_appends)  # version 0 + one per successful append

    checks = []

    df = spark.read.format("delta").load(args.table)

    # --- 5. READABLE (do first; everything else depends on scanning) ---
    try:
        actual_rows = df.count()
        df.orderBy("writer_id", "append_seq", "row_seq").limit(5).collect()
        checks.append(("READABLE", True, f"scan ok, {actual_rows} rows"))
    except Exception as exc:  # noqa: BLE001
        checks.append(("READABLE", False, f"scan failed: {exc}"))
        report(args, checks, events, {})
        return 1

    # --- 1. ROW COUNT ---
    checks.append((
        "ROW COUNT",
        actual_rows == expected_rows,
        f"table={actual_rows} expected={expected_rows} "
        f"(from {len(ok_appends)} successful appends x {args.rows_per_append} rows)",
    ))

    # --- 2. COMPLETENESS ---
    per_append = {
        (r["writer_id"], r["append_seq"]): r["n"]
        for r in df.groupBy("writer_id", "append_seq").count().withColumnRenamed("count", "n").collect()
    }
    missing = [wa for wa in ok_appends if wa not in per_append]
    wrong_size = {
        wa: n for wa, n in per_append.items()
        if n != args.rows_per_append and wa in set(ok_appends)
    }
    unexpected = [wa for wa in per_append if wa not in set(ok_appends)]
    checks.append((
        "COMPLETENESS",
        not missing and not wrong_size and not unexpected,
        f"missing_appends={len(missing)} wrong_row_counts={len(wrong_size)} "
        f"unexpected_appends={len(unexpected)}"
        + (f" missing_sample={missing[:6]}" if missing else "")
        + (f" wrong_sample={dict(list(wrong_size.items())[:6])}" if wrong_size else "")
        + (f" unexpected_sample={unexpected[:6]}" if unexpected else ""),
    ))

    # --- 3. NO DUPLICATES ---
    distinct_rows = df.select("writer_id", "append_seq", "row_seq").distinct().count()
    checks.append((
        "NO DUPLICATES",
        distinct_rows == actual_rows,
        f"rows={actual_rows} distinct={distinct_rows}",
    ))

    # --- 4. LOG INTEGRITY ---
    sc = spark.sparkContext
    jvm = sc._jvm
    conf = sc._jsc.hadoopConfiguration()
    log_path = jvm.org.apache.hadoop.fs.Path(args.table + "/_delta_log")
    fs = log_path.getFileSystem(conf)
    statuses = fs.listStatus(log_path)
    names = [s.getPath().getName() for s in statuses]
    versions = sorted(
        int(m.group(1)) for n in names if (m := COMMIT_RE.match(n))
    )
    gaps = [v for v in range(versions[-1] + 1) if v not in set(versions)] if versions else [0]
    dupes = len(versions) - len(set(versions))
    tmp_leftovers = [n for n in names if n.endswith(".tmp")]
    checks.append((
        "LOG INTEGRITY",
        not gaps and not dupes and len(versions) == expected_commits,
        f"commit_versions={len(versions)} expected_commits={expected_commits} "
        f"max_version={versions[-1] if versions else None} gaps={gaps[:10]} dupes={dupes} "
        f"tmp_leftovers={len(tmp_leftovers)}",
    ))

    log_info = {
        "commit_versions": len(versions),
        "expected_commits": expected_commits,
        "gaps": gaps,
        "failed_appends": len(failed_appends),
    }
    report(args, checks, events, log_info)

    spark.stop()
    return 0 if all(ok for _, ok, _ in checks) else 1


def report(args, checks, events, log_info) -> None:
    failed_events = [e for e in events if e["event"] == "append_failed"]
    exception_histogram: dict[str, int] = {}
    for e in failed_events:
        for cls in e.get("jvm_exception_classes") or e.get("python_cause_chain") or ["unknown"]:
            exception_histogram[cls] = exception_histogram.get(cls, 0) + 1

    print("\n================ VALIDATION ================")
    all_ok = True
    for name, ok, detail in checks:
        all_ok &= ok
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    summary = {
        "table": args.table,
        "verdict": "PASS" if all_ok else "FAIL",
        "checks": [{"name": n, "ok": o, "detail": d} for n, o, d in checks],
        "appends_ok": sum(1 for e in events if e["event"] == "append_ok"),
        "appends_failed": len(failed_events),
        "failure_exception_histogram": exception_histogram,
        **log_info,
    }
    print("SUMMARY " + json.dumps(summary, indent=2))


if __name__ == "__main__":
    sys.exit(main())
