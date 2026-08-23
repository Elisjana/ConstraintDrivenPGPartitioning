#!/bin/bash
# Same as run_multi_k_reasoning_cordis_concurrent.sh, but each concurrent
# partition subprocess now also has its CPU usage capped (coresPerPartition =
# totalCores/effectiveParallelism, passed as spark.master=local[N]) so that
# effectiveParallelism subprocesses running at once don't each independently
# grab every core on the box and contend with each other. Whole graph is
# unaffected (still unrestricted, coresPerPartition=0 there) — this makes the
# comparison fair: both modes draw from the same total core budget.
#
# Writes into a NEW constraint-tag folder (suffix "_corecap") so the earlier
# sequential-run (GGD_0026+GGD_0011) and concurrent-no-corecap-run
# (GGD_0026+GGD_0011_concurrent) results are both left untouched. The
# whole-graph baseline is NOT re-run (per_partition-only change) — reuses the
# existing whole-graph run_id, since whole_dataset mode's code is unchanged.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
PARQUET_DIR="$PROJECT_ROOT/output/neo4jExport"
EXP_ROOT="$PROJECT_ROOT/reasoning_results_backup"
MANIFEST="$EXP_ROOT/multi_k_manifest.csv"
DATASET="CORDIS"
ALGORITHM="KaHIP_NoReplication_Fixed"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/cordis/v1/constraints.jsonl"

# Reuse the existing whole-graph run for GGD_0026+GGD_0011 — whole_dataset
# mode is untouched by this change, so there's no need to re-run it.
WHOLE_RUN_ID="run_20260710_094705"

CONSTRAINT_TAG=$(python3 -c "
import json
ids = []
with open('$CONSTRAINTS_JSONL') as f:
    for line in f:
        line = line.strip()
        if line:
            ids.append(json.loads(line).get('id', '?'))
print(('+'.join(ids) if ids else 'unknown') + '_corecap')
")

export JAVA_HOME=$JAVA_8_HOME
export PATH=$JAVA_8_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp
mkdir -p /mnt/fast/spark-tmp

K_VALUES=(2 4 8 16)

if [ ! -f "$JAR" ]; then
  echo "ERROR: shiner JAR not found at $JAR"
  echo "Run: sbt 'shinerModule/assembly'"
  exit 1
fi

echo "=================================================="
echo "  MULTI-K REASONING — CORDIS (concurrent partitions, core-capped) [CORECAP RUN]"
echo "  Dataset:   $DATASET"
echo "  Algorithm: $ALGORITHM"
echo "  k values:  ${K_VALUES[*]}"
echo "  ExpRoot:   $EXP_ROOT"
echo "  Constraint tag: $CONSTRAINT_TAG"
echo "  Reusing whole-graph run_id: $WHOLE_RUN_ID (whole_dataset mode unchanged)"
echo "=================================================="

mkdir -p "$EXP_ROOT"
if [ ! -f "$MANIFEST" ]; then
  echo "dataset,algorithm,k,run_id,start_time,log_file,constraint_tag" > "$MANIFEST"
fi

mkdir -p "$EXP_ROOT/$CONSTRAINT_TAG"
cp "$CONSTRAINTS_JSONL" "$EXP_ROOT/$CONSTRAINT_TAG/constraints_used.jsonl"

# Register the reused whole-graph run under the new tag (idempotent).
if ! grep -q "^$DATASET,$ALGORITHM,whole,$WHOLE_RUN_ID,.*,$CONSTRAINT_TAG$" "$MANIFEST"; then
  echo "$DATASET,$ALGORITHM,whole,$WHOLE_RUN_ID,$(date '+%Y-%m-%d %H:%M:%S'),reused_from_GGD_0026+GGD_0011,$CONSTRAINT_TAG" >> "$MANIFEST"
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
  echo "  Running per_partition reasoning for k=$K  [$ALGORITHM] (concurrent, core-capped)"
  echo "=================================================="

  mkdir -p "$PROJECT_ROOT/logs"
  LOG="$PROJECT_ROOT/logs/reasoning_cordis_k${K}_corecap.log"
  : > "$LOG"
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
  FREE_FAST=$(df -h /mnt/fast/ | awk 'NR==2{print $4}')
  echo "  [cleanup] Done — /mnt/fast: $FREE_FAST free"

done

echo ""
echo "=================================================="
echo "  MULTI-K REASONING COMPLETE (CORDIS, per_partition) [CORECAP RUN]"
echo "  Manifest:  $MANIFEST"
echo "=================================================="

echo "  Computing real (deduplicated, edge-identity) constraint preservation..."
python3 "$PROJECT_ROOT/compute_real_preservation.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] Real preservation computation failed — check output above."

echo "  Computing constraint satisfaction rate (whole graph + each individual partition)..."
python3 "$PROJECT_ROOT/compute_constraint_satisfaction.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] Constraint satisfaction computation failed — check output above."

echo "  Generating Excel + plots..."
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM" --exp-root "$EXP_ROOT" --constraint-tag "$CONSTRAINT_TAG"
echo "  Done. Results: reasoning_results_backup/$CONSTRAINT_TAG/excel_results/results_${DATASET}_${ALGORITHM}.xlsx"
