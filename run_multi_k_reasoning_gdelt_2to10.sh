#!/bin/bash
# GDELT equivalent of run_multi_k_reasoning_cordis_2to10.sh — K=2,4,6,8,10,
# sequential per-partition, writes into reasoning_results_backup/ tagged by
# dataset=GDELT so it coexists with CORDIS rows in the same shared manifest.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
PARQUET_DIR="$PROJECT_ROOT/output/neo4jExport"
EXP_ROOT="$PROJECT_ROOT/reasoning_results_backup"
MANIFEST="$EXP_ROOT/multi_k_manifest.csv"
DATASET="GDELT"
ALGORITHM="KaHIP_NoReplication_Fixed"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/gdelt/v1/constraints.jsonl"

# Tag by the constraint id(s) actually in use, so plots/xlsx for different
# constraint sets never share a filename and silently overwrite each other.
CONSTRAINT_TAG=$(python3 -c "
import json
ids = []
with open('$CONSTRAINTS_JSONL') as f:
    for line in f:
        line = line.strip()
        if line:
            ids.append(json.loads(line).get('id', '?'))
print('+'.join(ids) if ids else 'unknown')
")

export JAVA_HOME=$JAVA_8_HOME
export PATH=$JAVA_8_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH

# Redirect ALL temp/shuffle to /mnt/fast.
# SPARK_LOCAL_DIRS overrides spark.local.dir AND is inherited by the sHINER
# subprocess's inner Spark session.
export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
# GDELT's whole graph (~24.4M edges) is ~4.75x bigger than CORDIS's (~5.1M),
# and the multi-hop reasoning join can fan out large intermediate shuffle
# data — /mnt/fast alone (134G) can fill up mid-run. Spread across both
# disks, same reason run_kahip.sh already does this for KaHIP's own joins.
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp
mkdir -p /mnt/fast/spark-tmp /mnt/slow/home/yelisjana/spark-tmp

K_VALUES=(2 4 6 8 10)

if [ ! -f "$JAR" ]; then
  echo "ERROR: shiner JAR not found at $JAR"
  echo "Run: sbt 'shinerModule/assembly'"
  exit 1
fi

echo "=================================================="
echo "  MULTI-K REASONING — GDELT (sequential per-partition) [BACKUP RUN]"
echo "  Dataset:   $DATASET"
echo "  Algorithm: $ALGORITHM"
echo "  k values:  ${K_VALUES[*]}"
echo "  ExpRoot:   $EXP_ROOT"
echo "  Constraint tag: $CONSTRAINT_TAG"
echo "=================================================="

mkdir -p "$EXP_ROOT"
if [ ! -f "$MANIFEST" ]; then
  echo "dataset,algorithm,k,run_id,start_time,log_file,constraint_tag" > "$MANIFEST"
fi

# Persist the exact constraint set that produced these runs, keyed by tag —
# needed later by compute_real_preservation.py, independent of whatever
# constraints.jsonl happens to contain by the time that script runs.
mkdir -p "$EXP_ROOT/$CONSTRAINT_TAG"
cp "$CONSTRAINTS_JSONL" "$EXP_ROOT/$CONSTRAINT_TAG/constraints_used.jsonl"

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
  LOG="$PROJECT_ROOT/logs/reasoning_gdelt_k${K}_2to10.log"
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
    --conf "spark.local.dir=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp" \
    --conf "spark.driver.maxResultSize=10g" \
    --conf "spark.eventLog.enabled=false" \
    --conf "spark.sql.sources.useV1SourceList=parquet,csv,json,orc,text" \
    --conf "spark.driver.extraJavaOptions=-Dshiner.nodesFinalParquet=$NODES_K -Dshiner.relsFinalParquet=$RELS_K -Dshiner.mode=per_partition -Dshiner.experimentsRoot=$EXP_ROOT -Dconfig.file=$CONF_FILE" \
    "$JAR" \
    >> "$LOG" 2>&1

  STATUS=$?

  RUN_ID=$(grep "Creating new experiment run\|Reusing existing experiment run" "$LOG" 2>/dev/null | head -1 | grep -oE "run_[0-9_]+" || echo "unknown")

  echo "$DATASET,$ALGORITHM,$K,$RUN_ID,$START_TIME,$LOG,$CONSTRAINT_TAG" >> "$MANIFEST"

  if [ $STATUS -ne 0 ]; then
    echo "[ERROR] k=$K failed with status $STATUS — check $LOG"
  else
    echo "[OK] k=$K completed — run_id=$RUN_ID"
  fi

  echo "  [cleanup] Freeing disk after k=$K ..."
  rm -rf /mnt/fast/spark-tmp/blockmgr-* 2>/dev/null || true
  rm -rf /mnt/fast/spark-tmp/spark-* 2>/dev/null || true
  # NOTE: reasoning_shiner/ itself must NEVER be rm -rf'd — the project root's
  # reasoning_shiner is a symlink to this directory, and later stages need it
  # to still exist. Only its per-run work/<runId>/ subdirs are disposable
  # scratch, and even those we leave alone here (small; not worth the risk).
  FREE_FAST=$(df -h /mnt/fast/ | awk 'NR==2{print $4}')
  echo "  [cleanup] Done — /mnt/fast: $FREE_FAST free"

done

echo ""
echo "=================================================="
echo "  MULTI-K REASONING COMPLETE (GDELT, per_partition, K=2,4,6,8,10) [BACKUP RUN]"
echo "  Manifest:  $MANIFEST"
echo "=================================================="

echo "  Computing real (deduplicated, edge-identity) constraint preservation..."
python3 "$PROJECT_ROOT/compute_real_preservation.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] Real preservation computation failed — check output above."

echo "  Computing constraint satisfaction rate (whole graph + each individual partition)..."
python3 "$PROJECT_ROOT/compute_constraint_satisfaction.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] Constraint satisfaction computation failed — check output above."

echo "  Generating Excel + plots..."
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM" --exp-root "$EXP_ROOT" --constraint-tag "$CONSTRAINT_TAG"
echo "  Done. Results: reasoning_results_backup/$CONSTRAINT_TAG/excel_results/results_${DATASET}_${ALGORITHM}.xlsx"
