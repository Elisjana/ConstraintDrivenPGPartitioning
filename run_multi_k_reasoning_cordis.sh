#!/bin/bash
# Runs per_partition reasoning (sHINER) for each k value, CORDIS dataset.
# Writes a manifest file mapping k -> experiment run_id for result collection.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
PARQUET_DIR="$PROJECT_ROOT/output/neo4jExport"
MANIFEST="$PROJECT_ROOT/reasoning_results/multi_k_manifest.csv"
DATASET="CORDIS"
ALGORITHM="KaHIP_NoReplication_Fixed"

export JAVA_HOME=$JAVA_8_HOME
export PATH=$JAVA_8_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH

# Redirect ALL temp/shuffle to /mnt/fast.
# SPARK_LOCAL_DIRS overrides spark.local.dir AND is inherited by the sHINER
# subprocess's inner Spark session.
export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp
mkdir -p /mnt/fast/spark-tmp

K_VALUES=(2 4 8 16)

if [ ! -f "$JAR" ]; then
  echo "ERROR: shiner JAR not found at $JAR"
  echo "Run: bash run_java8_shiner_spark.sh (or sbt 'shinerModule/assembly')"
  exit 1
fi

echo "=================================================="
echo "  MULTI-K REASONING — CORDIS (post-ghost-replication)"
echo "  Dataset:   $DATASET"
echo "  Algorithm: $ALGORITHM"
echo "  k values:  ${K_VALUES[*]}"
echo "=================================================="

mkdir -p "$PROJECT_ROOT/reasoning_results"
if [ ! -f "$MANIFEST" ]; then
  echo "dataset,algorithm,k,run_id,start_time,log_file" > "$MANIFEST"
fi

for K in "${K_VALUES[@]}"; do
  NODES_K="$PARQUET_DIR/nodes_final_k${K}.parquet"
  RELS_K="$PARQUET_DIR/relations_final_k${K}.parquet"

  if [ ! -d "$NODES_K" ]; then
    echo "[SKIP] k=$K — parquet not found: $NODES_K"
    continue
  fi

  echo ""
  echo "=================================================="
  echo "  Running per_partition reasoning for k=$K  [$ALGORITHM]"
  echo "=================================================="

  mkdir -p "$PROJECT_ROOT/logs"
  LOG="$PROJECT_ROOT/logs/reasoning_cordis_k${K}.log"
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
    --conf "spark.driver.extraJavaOptions=-Dshiner.nodesFinalParquet=$NODES_K -Dshiner.relsFinalParquet=$RELS_K -Dshiner.mode=per_partition -Dconfig.file=$CONF_FILE" \
    "$JAR" \
    >> "$LOG" 2>&1

  STATUS=$?

  RUN_ID=$(grep "Creating new experiment run\|Reusing existing experiment run" "$LOG" 2>/dev/null | head -1 | grep -oE "run_[0-9_]+" || echo "unknown")

  echo "$DATASET,$ALGORITHM,$K,$RUN_ID,$START_TIME,$LOG" >> "$MANIFEST"

  if [ $STATUS -ne 0 ]; then
    echo "[ERROR] k=$K failed with status $STATUS — check $LOG"
  else
    echo "[OK] k=$K completed — run_id=$RUN_ID"
  fi

  echo "  [cleanup] Freeing disk after k=$K ..."
  rm -rf /mnt/fast/spark-tmp/blockmgr-* 2>/dev/null || true
  rm -rf /mnt/fast/spark-tmp/spark-* 2>/dev/null || true
  FREE_FAST=$(df -h /mnt/fast/ | awk 'NR==2{print $4}')
  echo "  [cleanup] Done — /mnt/fast: $FREE_FAST free"

done

echo ""
echo "=================================================="
echo "  MULTI-K REASONING COMPLETE (CORDIS, per_partition)"
echo "  Manifest:  $MANIFEST"
echo "=================================================="

echo "  Generating Excel + plots..."
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM"
echo "  Done. Results: reasoning_results/excel_results/results_${DATASET}_${ALGORITHM}.xlsx"
