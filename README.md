# spark42-s3-concurrency-demo

Empirical validation of a specific claim: that **Apache Spark 4.2 + Delta Lake
4.x + hadoop-aws 3.5.0 make multi-process (multi-driver) writes to a Delta
table on S3 safe by default** — i.e. that HADOOP-19256 (S3A native S3
conditional writes, `If-None-Match: *`) removes the need for the
DynamoDB-backed LogStore.

**Verdict on Delta 4.4.1: the claim does not hold.** Revalidated on Delta 4.5.0, which changes the default S3 commit path; see the update section below. With the default configuration, two
concurrent drivers can both "successfully" commit the same delta version; one
commit file is silently overwritten and its data is permanently lost. The
default `S3SingleDriverLogStore` commits via temp-file + `rename()`, and S3A's
conditional create (HADOOP-19256) does **not** protect the rename path. Details
below.

**Follow-up experiment (this branch): does adding
`fs.s3a.create.performance=true` change the outcome? No.** With both
`fs.s3a.create.conditional.enabled=true` (explicit) and
`fs.s3a.create.performance=true` set, 2 of 4 runs still silently lost
acknowledged appends (4 and 3 appends respectively), with the identical
failure signature. Neither property touches the rename path, so the race is
unchanged. A "no effect" result confirms the safe options remain the
DynamoDB LogStore, PR #7827's `S3LogStore`, or catalog-coordinated commits.

## Update: Delta Lake 4.5.0 revalidation (current verdict)

Delta Lake 4.5.0 adds native S3 conditional writes
([delta-io/delta#7827](https://github.com/delta-io/delta/pull/7827),
[#8127](https://github.com/delta-io/delta/pull/8127)). On a Hadoop 3.4.2+ runtime
with matching `hadoop-aws` (Spark 4.2 qualifies), Delta selects put-if-absent
commits automatically, with no DynamoDB and no LogStore override. This branch is
pinned to `io.delta:delta-spark_4.2_2.13:4.5.0` with `hadoop-aws:3.5.0`.

The 4.4.1 conclusion above no longer applies to the default configuration.
With 4.5.0, the default `s3a://` store resolves to
`io.delta.storage.S3LogStore`, and the writer logs show it:

```
DelegatingLogStore: LogStore LogStoreAdapter(io.delta.storage.S3LogStore) is used for scheme s3a
```

With `fs.s3a.create.conditional.enabled=false`, Delta 4.5.0 silently falls back
to `S3SingleDriverLogStore` and no error is raised. The `environment.txt`
`logStore_s3a` line reports the `LogStoreAdaptor` wrapper; the writer log line
above is the authoritative record of the store in use.

Results (LocalStack 4.11.1, `make probe` passed before every run, 6 writers x
20 appends x 10 rows, 1200 rows expected per run). Digests are in
`results-digest/d45-*`.

| Run | Config | Verdict | Rows | Commit files (expected 121) | Silently lost appends |
|---|---|---|---|---|---|
| d45-create-perf-w6-a20-r1 | default (both create properties ON) | PASS | 1200 | 121 | 0 |
| d45-create-perf-w6-a20-r2 | default (both create properties ON) | PASS | 1200 | 121 | 0 |
| d45-create-perf-w6-a20-r3 | default (both create properties ON) | PASS | 1200 | 121 | 0 |
| d45-props-off-w6-a20-r1 | control, both create properties OFF | PASS | 1200 | 121 | 0 |
| d45-props-off-w6-a20-r2 | control, both create properties OFF | PASS | 1200 | 121 | 0 |
| d45-conditional-off-w6-a20-r1 | `fs.s3a.create.conditional.enabled=false` | FAIL | 1180 | 119 | 2 (20 rows) |

Reading the results:

- Five of five runs with native conditional writes active passed. Every writer
  logged `S3LogStore`, with no commit gaps, duplicates, or leftover temp files.
- The conditional-off control failed with the same silent-loss signature as the
  4.4.1 baseline: writers reported 120 of 120 appends successful, with zero
  exceptions, and the table is missing two of them.
- The 4.4.1 baseline failed in 3 of 4 runs and the 4.4.1 experiment in 2 of 4.
  Five consecutive passes is meaningful but small-sample. A single pass proves
  little on its own; the control shows the harness still detects the race when
  conditional writes are disabled.
- Per the Delta 4.5.0 release notes, the native path commits with a conditional
  put rather than temp-file + rename. This branch has not verified that at the
  code level, so treat the mechanism as the release notes' claim.

Still to do before production architecture decisions: re-run against real AWS
S3. LocalStack is not AWS.

## Dependency matrix (pinned and verified at runtime)

| Component | Version | Why |
|---|---|---|
| Spark | 4.2.0 (docker `apache/spark:4.2.0-scala2.13-java21-python3-ubuntu`) | Latest 4.2.x docker image; no 4.2.1 image published |
| delta-spark (Maven) | `io.delta:delta-spark_4.2_2.13:4.5.0` | Delta publishes per-Spark-version artifacts; `_4.2_2.13` is the Spark 4.2 build. Native S3 conditional writes (4.5.0+). The 4.4.1 results below used `4.4.1` |
| hadoop-aws (Maven) | `org.apache.hadoop:hadoop-aws:3.5.0` | Matches Spark 4.2's Hadoop (SPARK-55657); contains HADOOP-19256 |
| LocalStack | `localstack/localstack:4.11.1` | Enforces S3 conditional writes (verified by `make probe`). The 2026.x images require a license token |
| Java | 21 | Spark 4.2 requires Java 17/21 |
| Scala | 2.13.18 | Matches the `_2.13` artifacts |

Runtime environment report (from `results/*/environment.txt`):

```
spark 4.2.0 | scala 2.13.18 | java 21 | hadoop 3.5.0
spark.delta.logStore.s3.impl = io.delta.storage.S3SingleDriverLogStore (default)

# experiment runs (create-perf-*, this branch's default):
fs.s3a.create.conditional.enabled = true   (explicit)
fs.s3a.create.performance = true           (explicit)

# baseline/control runs (default-*, conditional-off-*, props-off-*):
fs.s3a.create.conditional.enabled = true (default)
fs.s3a.create.performance = false (default)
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
expected per run). See `results-digest/<label>.summary.txt` (copied from
`results/<label>/summary.txt`) and the machine-readable event stream in
`results/<label>/writer-*.log`.

### Baseline: default config (recorded first, before this branch's changes)

| Run | Config | Verdict | Silently lost appends | Commit files (expected 121) |
|---|---|---|---|---|
| default-w6-a20 | default (conditional create ON by default) | FAIL | 1 | 120 |
| conditional-off-w6-a20 | `fs.s3a.create.conditional.enabled=false` | FAIL | 1 | 120 |
| default-w6-a20-r2 | default | FAIL | 3 | 118 |
| default-w6-a20-r3 | default | PASS | 0 | 121 |

### Experiment: both S3A create properties ON

Config: `fs.s3a.create.conditional.enabled=true` (explicit) +
`fs.s3a.create.performance=true`, applied in `scripts/spark_common.py`
(this branch's default; `DEMO_S3A_CREATE_PROPS=0` disables both).

| Run | Config | Verdict | Silently lost appends | Commit files (expected 121) |
|---|---|---|---|---|
| create-perf-w6-a20 | both properties ON | FAIL | 4 | 117 |
| create-perf-w6-a20-r2 | both properties ON | PASS | 0 | 121 |
| create-perf-w6-a20-r3 | both properties ON | PASS | 0 | 121 |
| create-perf-w6-a20-r4 | both properties ON | FAIL | 3 | 118 |
| props-off-w6-a20 | control, both properties OFF (baseline config) | PASS | 0 | 121 |

**Comparison: the properties had no effect.** 2 of 4 experiment runs silently
lost acknowledged appends (4 and 3), vs 3 of 4 baseline runs (1, 1, 3). The
failure signature is identical in every detail (see below). The one props-off
control passed — the race is timing-dependent, so a passing run proves
nothing; baseline run r3 also passed.

### Key properties of the failure (identical across all failing runs, both configs)

- **Silent.** Every failing run: 120 appends reported success to their
  writers, 0 exceptions, 0 failed transactions — yet 1–4 of those appends'
  rows were permanently missing from the table.
- **Timing-dependent.** Clean passes occur in both configurations; the race
  needs two drivers committing the same version within a narrow window. A
  passing test run proves nothing.
- **Independent of both S3A create properties.** The conditional-create
  control (baseline) failed identically, and the create-performance
  experiment runs failed identically, because **neither flag touches the
  commit path (rename)**. This directly answers the follow-up question about
  `fs.s3a.create.conditional.enabled`: it still never touches the commit
  path, and adding `fs.s3a.create.performance=true` does not change that —
  the losing drivers' `tmp_leftovers` (4 and 2 in the failing experiment
  runs) prove commits still go through temp-file + rename.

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

`fs.s3a.create.performance=true` does not change this either. It only removes
the overwrite `exists()` pre-check on `create()` calls, relying on conditional
create to make the write itself the check. The Delta commit never calls
`create()` on the final `_delta_log/<version>.json` — it writes a temp file
and renames — so there is no `create()` race window on the commit path for
the property to close. The experiment runs above confirm this empirically:
same silent overwrites, same temp-file leftovers, with the property on.

Evidence that the conditional path itself is fine: the per-commit **checksum**
file writer (`ChecksumFileManager`) uses `create(overwrite=false)`, and its
collision *was* caught in every config — e.g. `FileAlreadyExistsException:
Rename destination ...00000000000000000008.crc already exists` in
`create-perf-w6-a20` (8 occurrences) and `....10.crc` in `default-w6-a20` —
a WARN, checksums are optional. The commit JSON gets no such protection
because it goes through rename.

### What this means for the blog post

The post's claim that "for clusters running Spark 4.2, multi-cluster writes to
S3 are safe **by default** — no DynamoDB table, no extra coordination service"
is **not correct** for Delta Lake 4.4.1. The default S3 LogStore still commits
through an unprotected rename. The follow-up experiment closes the remaining
loophole: tuning the S3A `create()` path
(`fs.s3a.create.conditional.enabled=true` +
`fs.s3a.create.performance=true`) **does not help** — 2 of 4 runs still
silently lost acknowledged appends, because the commit path never calls
`create()` on the final version file. The safe options remain:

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
make test      # 6 writers x 20 appends x 10 rows, both S3A create properties ON
make test-props-off         # control: both properties OFF (baseline config)
make test-conditional-off   # control: baseline + fs.s3a.create.conditional.enabled=false
make down      # tear down
```

`make test-all` runs probe + warm + the experiment run + the props-off control.

Environment overrides used for the Delta 4.5.0 runs:

- `LOCALSTACK_PORT` (default `4566`) sets the host port for LocalStack. Set it
  if another LocalStack already holds 4566.
- `DEMO_S3_ENDPOINT` must match the port, e.g. `http://localhost:14566`.
- `SPARK_HOME` points at a Spark 4.2 distribution when `tools/` is not present
  in this worktree.

The two properties under test are applied in `scripts/spark_common.py` and are
**on by default on this branch**. Set `DEMO_S3A_CREATE_PROPS=0` (or
`false`/`off`) in the environment to run without them — this reproduces the
baseline configuration exactly (verified per run in
`results/<label>/environment.txt`). Each run's `summary.txt` and
`environment.txt` record which config was active.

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
results-digest/                committed summaries + environment reports per run
```

## Caveats

- Tested against LocalStack, not real AWS S3. The 4.5.0 runs were executed after the port parameterisation (`LOCALSTACK_PORT`, default 4566). The probe verifies LocalStack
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
