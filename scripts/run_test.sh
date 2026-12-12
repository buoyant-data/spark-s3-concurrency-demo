#!/usr/bin/env bash
# Concurrency test harness.
#
#   scripts/run_test.sh <label> [writers] [appends] [rows-per-append] [key=value spark conf...]
#
# Resets the table, launches <writers> separate OS processes (one spark-submit
# each) hammering the same Delta table with small appends, then validates the
# outcome and reports observed conflict behaviour.
set -uo pipefail

LABEL="${1:?label required}"
WRITERS="${2:-6}"
APPENDS="${3:-20}"
ROWS="${4:-10}"
shift || true; shift || true; shift || true; shift || true
EXTRA_CONFS=("$@")

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=env.sh
source "$REPO_DIR/scripts/env.sh"

RUN_DIR="$REPO_DIR/results/$LABEL"
rm -rf "$RUN_DIR"
mkdir -p "$RUN_DIR"

SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
PACKAGES="io.delta:delta-spark_4.2_2.13:4.5.0,org.apache.hadoop:hadoop-aws:3.5.0"

submit() { # submit <app.py> <logfile> [extra args...]
  local app="$1" log="$2"; shift 2
  local conf_args=()
  for kv in "${EXTRA_CONFS[@]:-}"; do
    [ -n "$kv" ] && conf_args+=(--conf "$kv")
  done
  PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}" "$SPARK_SUBMIT" \
    --master "local[2]" \
    --packages "$PACKAGES" \
    --conf "spark.driver.memory=1g" \
    --conf "spark.sql.shuffle.partitions=2" \
    "${conf_args[@]}" \
    "$app" "$@" >>"$log" 2>&1
}

echo "== [$LABEL] resetting table =="
submit "$REPO_DIR/scripts/setup_table.py" "$RUN_DIR/setup.log"
if ! grep -q "table ready" "$RUN_DIR/setup.log"; then
  echo "SETUP FAILED — see $RUN_DIR/setup.log" >&2
  exit 2
fi
grep "^ENV " "$RUN_DIR/setup.log" | tee "$RUN_DIR/environment.txt"

echo "== [$LABEL] launching $WRITERS writers x $APPENDS appends x $ROWS rows =="
pids=()
for w in $(seq 0 $((WRITERS - 1))); do
  submit "$REPO_DIR/scripts/writer.py" "$RUN_DIR/writer-$w.log" \
    --writer-id "$w" --appends "$APPENDS" --rows-per-append "$ROWS" &
  pids+=($!)
done

writer_rcs=()
for i in "${!pids[@]}"; do
  wait "${pids[$i]}"
  writer_rcs+=("writer-$i rc=$?")
done
echo "== [$LABEL] writers finished: ${writer_rcs[*]} =="

echo "== [$LABEL] validating =="
submit "$REPO_DIR/scripts/validate.py" "$RUN_DIR/validate.log" \
  --appends "$APPENDS" --rows-per-append "$ROWS" --reports "$RUN_DIR"
validation_rc=$?
sed -n '/================ VALIDATION/,$p' "$RUN_DIR/validate.log"

{
  echo "run: $LABEL"
  echo "writers: $WRITERS  appends_per_writer: $APPENDS  rows_per_append: $ROWS"
  echo "s3a_create_props (DEMO_S3A_CREATE_PROPS): ${DEMO_S3A_CREATE_PROPS:-1 (default on)}"
  echo "extra_spark_conf: ${EXTRA_CONFS[*]:-<none>}"
  echo "writer_exit: ${writer_rcs[*]}"
  echo "validation_exit: $validation_rc"
  echo "--- conflict telemetry (counts across all writer driver logs) ---"
  for pat in "RemoteFileChangedException" "FileAlreadyExistsException" \
             "ConcurrentWriteException" "ConcurrentAppendException" \
             "delta.commit.allAttempts" "PreconditionFailed"; do
    n=$(grep -c "$pat" "$RUN_DIR"/writer-*.log 2>/dev/null | awk -F: '{s+=$2} END {print s+0}')
    echo "  $pat: $n"
  done
  echo "--- append outcomes ---"
  echo "  append_ok: $(grep -h '"event": "append_ok"' "$RUN_DIR"/writer-*.log | wc -l)"
  echo "  append_failed: $(grep -h '"event": "append_failed"' "$RUN_DIR"/writer-*.log | wc -l)"
  grep -h '"event": "append_failed"' "$RUN_DIR"/writer-*.log \
    | grep -o '"error_head": "[^"]*"' | sort | uniq -c | head -20 || true
} | tee "$RUN_DIR/summary.txt"

exit $validation_rc
