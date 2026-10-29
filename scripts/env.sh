# Shared environment for the demo scripts. Source this file.
# Spark 4.2 requires Java 17 or 21 (Java 25 is not supported).

REPO_DIR="${REPO_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

if [ -z "${SPARK_HOME:-}" ]; then
  for cand in "$REPO_DIR"/tools/spark-4.2* /opt/spark-4.2*; do
    if [ -x "$cand/bin/spark-submit" ]; then
      SPARK_HOME="$cand"
      break
    fi
  done
fi
export SPARK_HOME="${SPARK_HOME:?SPARK_HOME not found - put a Spark 4.2 distribution under tools/}"

if [ -z "${JAVA_HOME:-}" ]; then
  for cand in /usr/lib/jvm/java-21-openjdk-amd64 /usr/lib/jvm/java-17-openjdk-amd64; do
    if [ -x "$cand/bin/java" ]; then
      JAVA_HOME="$cand"
      break
    fi
  done
fi
export JAVA_HOME="${JAVA_HOME:?JAVA_HOME not found - need JDK 17 or 21}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
