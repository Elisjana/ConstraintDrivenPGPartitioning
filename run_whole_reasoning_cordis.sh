#!/bin/bash
# Runs whole_dataset reasoning (sHINER) — no partitioning, full CORDIS graph.
# Mirrors run_multi_k_reasoning_cordis.sh but for the whole_dataset baseline.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
MANIFEST="$PROJECT_ROOT/reasoning_results/multi_k_manifest.csv"
DATASET="CORDIS"
ALGORITHM="KaHIP_NoReplication_Fixed"

export JAVA_HOME=$JAVA_8_HOME
export PATH=$JAVA_8_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp
mkdir -p /mnt/fast/spark-tmp

if [ ! -f "$JAR" ]; then
  echo "ERROR: shiner JAR not found at $JAR"
  exit 1
fi

echo "=================================================="
echo "  WHOLE-GRAPH REASONING — CORDIS (no partitioning)"
echo "  Dataset:   $DATASET"
echo "  Algorithm: $ALGORITHM"
echo "=================================================="

mkdir -p "$PROJECT_ROOT/reasoning_results"
if [ ! -f "$MANIFEST" ]; then
  echo "dataset,algorithm,k,run_id,start_time,log_file" > "$MANIFEST"
fi

mkdir -p "$PROJECT_ROOT/logs"
LOG="$PROJECT_ROOT/logs/reasoning_cordis_whole.log"
: > "$LOG"   # truncate — avoid the stale-grep bug from log appending across runs
START_TIME=$(date '+%Y-%m-%d %H:%M:%S')

nohup $SPARK_HOME/bin/spark-submit \
  --class shinerModule.Main \
  --master local[*] \
  --deploy-mode client \
  --driver-memory 32g \
  --executor-memory 32g \
  --executor-cores 8 \
  --conf "spark.hadoop.fs.defaultFS=file:///" \
  --conf "spark.local.dir=/mnt/fast/spark-tmp" \
  --conf "spark.driver.maxResultSize=10g" \
  --conf "spark.eventLog.enabled=false" \
  --conf "spark.sql.sources.useV1SourceList=parquet,csv,json,orc,text" \
  --conf "spark.driver.extraJavaOptions=-Dshiner.mode=whole_dataset -Dconfig.file=$CONF_FILE" \
  "$JAR" \
  >> "$LOG" 2>&1

STATUS=$?

RUN_ID=$(grep "Creating new experiment run\|Reusing existing experiment run" "$LOG" 2>/dev/null | head -1 | grep -oE "run_[0-9_]+" || echo "unknown")

echo "$DATASET,$ALGORITHM,whole,$RUN_ID,$START_TIME,$LOG" >> "$MANIFEST"

if [ $STATUS -ne 0 ]; then
  echo "[ERROR] whole_dataset run failed with status $STATUS — check $LOG"
else
  echo "[OK] whole_dataset completed — run_id=$RUN_ID"
fi

echo "  [cleanup] Freeing disk ..."
rm -rf /mnt/fast/spark-tmp/blockmgr-* 2>/dev/null || true
rm -rf /mnt/fast/spark-tmp/spark-* 2>/dev/null || true

echo ""
echo "=================================================="
echo "  WHOLE-GRAPH REASONING COMPLETE"
echo "  Manifest:  $MANIFEST"
echo "=================================================="

echo "  Generating Excel + plots..."
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM"
echo "  Done."
