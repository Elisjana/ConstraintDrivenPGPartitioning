#!/bin/bash
# Resume-only script: LDBC KaHIP baseline reasoning crashed on k=5 due to a
# schema-union bug in shinerModule (now fixed, jar rebuilt). k=2/3/4 already
# completed successfully and are left untouched. This picks up exactly where
# it left off — k=5, k=6 reasoning (reusing the already-computed KaHIP
# partition parquet files, no re-partitioning) — then runs Stage 4 exports,
# writing into the SAME reasoning_results_baselines/KAHIP/LDBC/kahip/ tree.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"

JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK2_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
SHINER_JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"

DATASET="LDBC"
DATASET_LOWER="ldbc"
ALGO="kahip"
ALGORITHM="KaHIP_Baseline_Pure"

EXP_ROOT="$PROJECT_ROOT/reasoning_results_baselines/KAHIP/$DATASET/$ALGO"
MANIFEST="$EXP_ROOT/multi_k_manifest.csv"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/$DATASET_LOWER/v1/constraints.jsonl"
PARQUET_DIR="$PROJECT_ROOT/benchmark/output/$DATASET/$ALGO"
K_VALUES=(5 6)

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

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }
mkdir -p "$PROJECT_ROOT/logs"

export JAVA_HOME=$JAVA_8_HOME
export SPARK_HOME=$SPARK2_HOME
export PATH=$JAVA_8_HOME/bin:$SPARK2_HOME/bin:$SPARK2_HOME/sbin:$PATH
export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp

if [ ! -f "$SHINER_JAR" ]; then
  echo "ERROR: shiner JAR not found at $SHINER_JAR"
  exit 1
fi

log "===== [$DATASET / $ALGORITHM] RESUME: Reasoning k=5,6 (schema-union bug fixed) ====="

for K in "${K_VALUES[@]}"; do
  NODES_K="$PARQUET_DIR/nodes_final_k${K}.parquet"
  RELS_K="$PARQUET_DIR/relations_final_k${K}.parquet"

  if [ ! -d "$NODES_K" ]; then
    echo "[SKIP] k=$K — parquet not found: $NODES_K"
    continue
  fi

  echo ""
  echo "=================================================="
  echo "  BASELINE REASONING — $DATASET  [$ALGORITHM]  k=$K"
  echo "=================================================="

  LOG="$PROJECT_ROOT/logs/reasoning_baseline_${DATASET_LOWER}_${ALGO}_k${K}.log"
  : > "$LOG"
  START_TIME=$(date '+%Y-%m-%d %H:%M:%S')

  $SPARK2_HOME/bin/spark-submit \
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
    --conf "spark.driver.extraJavaOptions=-Dshiner.nodesFinalParquet=$NODES_K -Dshiner.relsFinalParquet=$RELS_K -Dshiner.mode=per_partition -Dshiner.experimentsRoot=$EXP_ROOT -DactiveDataset=$DATASET -DactiveDatasetLower=$DATASET_LOWER -Dconfig.file=$CONF_FILE" \
    "$SHINER_JAR" \
    >> "$LOG" 2>&1

  STATUS=$?
  RUN_ID=$(grep "Creating new experiment run\|Reusing existing experiment run" "$LOG" 2>/dev/null | head -1 | grep -oE "run_[0-9_]+" || echo "unknown")

  echo "$DATASET,$ALGORITHM,$K,$RUN_ID,$START_TIME,$LOG,$CONSTRAINT_TAG" >> "$MANIFEST"

  if [ $STATUS -ne 0 ]; then
    echo "[ERROR] k=$K failed with status $STATUS — check $LOG"
    exit $STATUS
  else
    echo "[OK] k=$K completed — run_id=$RUN_ID"
  fi

  rm -rf /mnt/fast/spark-tmp/blockmgr-* /mnt/fast/spark-tmp/spark-* 2>/dev/null || true
done

log "===== [$DATASET / $ALGORITHM] STAGE 4: Generating Excel + plots ====="
python3 "$PROJECT_ROOT/compute_real_preservation.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] preservation computation failed"
python3 "$PROJECT_ROOT/compute_constraint_satisfaction.py" --dataset "$DATASET" --tag "$CONSTRAINT_TAG" --exp-root "$EXP_ROOT" || echo "[WARN] satisfaction computation failed"
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM" --exp-root "$EXP_ROOT" --constraint-tag "$CONSTRAINT_TAG" || echo "[WARN] export failed"

log "===== [$DATASET / $ALGORITHM] BASELINE RUN COMPLETE ====="
echo "  Results: reasoning_results_baselines/KAHIP/$DATASET/$ALGO/$CONSTRAINT_TAG/"
