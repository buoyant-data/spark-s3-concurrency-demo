# spark42-s3-concurrency-demo

Empirical validation of a specific claim: that **Apache Spark 4.2 + Delta Lake
4.x + hadoop-aws 3.5.0 make multi-process (multi-driver) writes to a Delta
table on S3 safe by default** — i.e. that HADOOP-19256 (S3A native S3
conditional writes, `If-None-Match: *`) removes the need for the
DynamoDB-backed LogStore.

**Verdict: the claim does not hold.** With the default configuration, two
concurrent drivers can both "successfully" commit the same delta version; one
commit file is silently overwritten and its data is permanently lost. The
default `S3SingleDriverLogStore` commits via temp-file + `rename()`, and S3A's
conditional create (HADOOP-19256) does **not** protect the rename path. Details
below.

## Dependency matrix (pinned and verified at runtime)

| Component | Version | Why |
|---|---|---|
| Spark | 4.2.0 (docker `apache/spark:4.2.0-scala2.13-java21-python3-ubuntu`) | Latest 4.2.x docker image; no 4.2.1 image published |
| delta-spark (Maven) | `io.delta:delta-spark_4.2_2.13:4.4.1` | Delta publishes per-Spark-version artifacts; `_4.2_2.13` is the Spark 4.2 build. Latest 4.x |
| hadoop-aws (Maven) | `org.apache.hadoop:hadoop-aws:3.5.0` | Matches Spark 4.2's Hadoop (SPARK-55657); contains HADOOP-19256 |
| LocalStack | `localstack/localstack:4.11.1` | Enforces S3 conditional writes (verified by `make probe`). The 2026.x images require a license token |
| Java | 21 | Spark 4.2 requires Java 17/21 |
| Scala | 2.13.18 | Matches the `_2.13` artifacts |

Runtime environment report (from `results/*/environment.txt`):

```
spark 4.2.0 | scala 2.13.18 | java 21 | hadoop 3.5.0
fs.s3a.create.conditional.enabled = true (default)
spark.delta.logStore.s3.impl = io.delta.storage.S3SingleDriverLogStore (default)
```

## What the experiment does

1. `compose.yml` starts LocalStack S3 and creates bucket `delta-concurrency-demo`.
2. `scripts/probe_conditionals.sh` **verifies the store under test actually
   enforces conditional writes** — a sequential `If-None-Match: *` probe and a
   20-way concurrent probe (exactly one PUT may succeed). Without this, results
   are meaningless.
3. `scripts/run_test.sh` resets a fresh Delta table, then launches N separate
   OS processes (one `spark-submit` / JVM driver each) that concurrently append
   M batches of uniquely-marked rows to the same table.
4. `scripts/validate.py` cross-checks the writers' own success/failure event
   logs against the final table state: row counts, per-append completeness,
   duplicate detection, `_delta_log` version sequentiality, readability.

## Results

Runs: 6 writers x 20 appends x 10 rows (120 acknowledged appends = 1200 rows
expected per run). See `results/<label>/summary.txt` and the machine-readable
event stream in `results/<label>/writer-*.log`.

| Run | Config | Verdict | Silently lost appends | Commit files (expected 121) |
|---|---|---|---|---|
| default-w6-a20 | default (conditional create ON) | FAIL | 1 | 120 |
| conditional-off-w6-a20 | `fs.s3a.create.conditional.enabled=false` | FAIL | 1 | 120 |
| default-w6-a20-r2 | default | FAIL | 3 | 118 |
| default-w6-a20-r3 | default | PASS | 0 | 121 |

Key properties of the failure:

- **Silent.** Across all runs: 480 appends reported success to their writers,
  0 exceptions, 0 failed transactions — yet 5 of those appends' rows were
  permanently missing from the table.
- **Timing-dependent.** r3 passed cleanly; the race needs two drivers
  committing the same version within a narrow window. A passing test run
  proves nothing.
- **Independent of the conditional-create flag.** The control run with
  `fs.s3a.create.conditional.enabled=false` failed identically, because the
  flag never touches the commit path (rename).

Root cause, reconstructed from driver logs and object eTags on run
`default-w6-a20`: **two drivers committed the same version 10**. Writer 3's
`...10.json` (txnId `9ea9295e`) was later overwritten by writer 4's
`...10.json` (txnId `dc5b139a`) — the surviving file's content is writer 4's,
and writer 3's own later snapshots show the object's eTag changed underneath
it. Both drivers logged `Committed delta #10` and proceeded. The losing
driver's data files remain in S3 as unreferenced orphans (VACUUM bait).

### Why conditional writes did not help

`HadoopFileSystemLogStore.write(actions, overwrite=false)` (the code the
default `S3SingleDriverLogStore` uses) is:

```java
if (getFileSystemUnsafe(...).exists(path)) {          // 1. TOCTOU pre-check
    throw new FileAlreadyExistsException(path.toString());
}
...
writeWithRename(...) // 2. write temp file, then fs.rename(tempPath, path)
```

HADOOP-19256's conditional create protects `FileSystem.create(overwrite=false)`.
It does **not** protect `FileSystem.rename()`: S3A rename is copy + delete and
its destination existence check is not atomic with the copy. Two drivers that
both pass step 1 before either renames will both rename "successfully", and the
second copy silently overwrites the first driver's commit file.

Evidence that the conditional path itself is fine: the per-commit **checksum**
file writer (`ChecksumFileManager`) uses `create(overwrite=false)`, and its
collision *was* caught (`FileAlreadyExistsException: Rename destination ...
.10.crc already exists` — a WARN, checksums are optional). The commit JSON gets
no such protection because it goes through rename.

### What this means for the blog post

The post's claim that "for clusters running Spark 4.2, multi-cluster writes to
S3 are safe **by default** — no DynamoDB table, no extra coordination service"
is **not correct** for Delta Lake 4.4.1. The default S3 LogStore still commits
through an unprotected rename. The safe options remain:

- the DynamoDB LogStore (`S3DynamoDBLogStore`), or
- the opt-in native `io.delta.storage.S3LogStore` from
  [delta-io/delta#7827](https://github.com/delta-io/delta/pull/7827) once
  merged/released (it uses conditional `create` directly, which S3A 3.4.2+
  *does* make atomic), or
- catalog-coordinated commits.

Until then, Spark 4.2 + hadoop-aws 3.5.0 conditional writes are necessary but
**not sufficient** for safe multi-driver S3 commits.

## Prerequisites

- docker + docker compose v2
- JDK 17 or 21 (`JAVA_HOME` auto-detected by `scripts/env.sh`)
- python3
- A Spark 4.2 distribution unpacked under `tools/` (not committed). Either:
  - `docker pull apache/spark:4.2.0-scala2.13-java21-python3-ubuntu`,
    `docker create --name x <img> && docker cp x:/opt/spark tools/spark-4.2.0 && docker rm x`, or
  - download `spark-4.2.1-bin-hadoop3.tgz` and unpack it under `tools/`.

## How to run

```bash
make up        # start LocalStack, create bucket
make probe     # REQUIRED: verify conditional-write enforcement
make warm      # resolve maven deps once, smoke-test the pipeline (1 writer)
make test      # 6 writers x 20 appends x 10 rows, default config
make test-conditional-off   # control run with fs.s3a.create.conditional.enabled=false
make down      # tear down
```

`make test-all` runs probe + warm + both experiments.

Exit code of a test run is the validator's verdict: 0 = table intact, 1 =
corruption detected (see the `[PASS]/[FAIL]` block and
`results/<label>/summary.txt` for conflict telemetry).

## Repo layout

```
compose.yml                    LocalStack S3 + bucket init
Makefile                       up/down/probe/warm/test targets
scripts/env.sh                 JAVA_HOME / SPARK_HOME detection
scripts/spark_common.py        shared SparkSession builder (S3A + Delta config)
scripts/setup_table.py         reset the test table (fresh version 0)
scripts/writer.py              one writer process (emits EVENT json lines)
scripts/validate.py            post-run validation + summary
scripts/run_test.sh            harness: setup -> N parallel writers -> validate
scripts/probe_conditionals.sh  conditional-write enforcement probe
results/<label>/               per-run logs, summaries (gitignored)
```

## Caveats

- Tested against LocalStack, not real AWS S3. The probe verifies LocalStack
  enforces `If-None-Match` semantics, and the failure we observe is on the
  S3A **rename** path, whose (lack of) atomicity is a client-side property —
  real S3 would behave the same. We still recommend re-running against real
  S3 before changing production architecture.
- Spark 4.2.0 vs 4.2.1: the docker image is 4.2.0 (no 4.2.1 image exists).
  Nothing in this failure mode is patch-sensitive.
- pyspark was not pip-installed; the PySpark runtime comes from the Spark
  distribution (equivalent bits, plus the distribution's `spark-submit`).
- Delta 4.4.1's `S3SingleDriverLogStore.write()` adds a JVM-local path lock
  around the same exists+rename sequence; it only protects threads within one
  driver, which is why multi-driver corruption is still possible.
