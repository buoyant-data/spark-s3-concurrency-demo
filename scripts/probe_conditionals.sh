#!/usr/bin/env bash
# Verify that the LocalStack S3 under test actually enforces S3 conditional
# writes. If this fails, every downstream concurrency result is meaningless
# (a non-enforcing store makes safe configurations look unsafe).
#
#   scripts/probe_conditionals.sh [bucket]
set -uo pipefail

BUCKET="${1:-delta-concurrency-demo}"
KEY="_probe/conditional-write-test.txt"
KEY2="_probe/concurrent-conditional-test.txt"
CONTAINER=spark42-s3-demo-localstack

tmpd=$(mktemp -d)
trap 'rm -rf "$tmpd"' EXIT
echo one > "$tmpd/one.txt"
echo two > "$tmpd/2.txt"

awsl_cp() { # copy a host file into the container and put-object it
  local hostfile="$1" key="$2"; shift 2
  local base; base=$(basename "$hostfile")
  docker cp "$hostfile" "$CONTAINER:/tmp/$base"
  docker exec -i "$CONTAINER" awslocal s3api put-object \
    --bucket "$BUCKET" --key "$key" --body "/tmp/$base" "$@"
}

echo "== sequential probe: second If-None-Match:* PUT must fail with PreconditionFailed =="
awsl_cp "$tmpd/one.txt" "$KEY" --if-none-match '*' >/dev/null
out=$(awsl_cp "$tmpd/2.txt" "$KEY" --if-none-match '*' 2>&1)
echo "$out" | head -3
if echo "$out" | grep -q "PreconditionFailed"; then
  echo "PASS: duplicate conditional PUT rejected (PreconditionFailed)"
else
  echo "FAIL: conditional write was NOT enforced" >&2
  exit 1
fi

echo "== concurrent probe: 20 parallel conditional PUTs to one key, exactly 1 must succeed =="
pids=()
for i in $(seq 1 20); do
  echo "writer-$i" > "$tmpd/w$i.txt"
  ( awsl_cp "$tmpd/w$i.txt" "$KEY2" --if-none-match '*' >"$tmpd/$i.out" 2>&1; echo $? > "$tmpd/$i.rc" ) &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p"; done
ok=0; precondition_failed=0; other=0
for f in "$tmpd"/*.rc; do
  [ -f "$f" ] || continue
  rc=$(cat "$f")
  if [ "$rc" = "0" ]; then ok=$((ok+1));
  elif grep -q "PreconditionFailed" "${f%.rc}.out"; then precondition_failed=$((precondition_failed+1));
  else other=$((other+1)); fi
done
echo "succeeded=$ok precondition_failed=$precondition_failed other=$other"
if [ "$ok" -eq 1 ] && [ "$other" -eq 0 ]; then
  echo "PASS: LocalStack serializes concurrent conditional PUTs correctly"
else
  echo "FAIL: LocalStack did NOT enforce conditional writes under concurrency" >&2
  exit 1
fi
