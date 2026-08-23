#!/bin/bash
# DBLP equivalent of run_whole_reasoning_cordis_backup.sh / _gdelt_backup.sh /
# _ldbc_backup.sh — whole-graph (no partitioning) baseline, writes into
# reasoning_results_backup/ tagged by dataset=DBLP so it coexists with
# CORDIS/GDELT/LDBC rows in the same shared manifest.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
JAVA_8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
SPARK_HOME="/home/spark/spark-2.4.6-bin-hadoop2.7"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
EXP_ROOT="$PROJECT_ROOT/reasoning_results_backup"
MANIFEST="$EXP_ROOT/multi_k_manifest.csv"
DATASET="DBLP"
ALGORITHM="KaHIP_NoReplication_Fixed"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/dblp/v1/constraints.jsonl"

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

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
# Spread shuffle/spill across both disks — same reason run_kahip.sh and the
# GDELT/LDBC reasoning scripts do this: large graphs can fan out enough
# intermediate join data to fill /mnt/fast alone. DBLP is the largest raw
# dataset used so far (papers_isAbout_topics.csv alone is 1.8GB), so this
# matters even more here.
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp
mkdir -p /mnt/fast/spark-tmp /mnt/slow/home/yelisjana/spark-tmp

if [ ! -f "$JAR" ]; then
  echo "ERROR: shiner JAR not found at $JAR"
  exit 1
fi

echo "=================================================="
echo "  WHOLE-GRAPH REASONING — DBLP (no partitioning) [BACKUP RUN]"
echo "  Dataset:   $DATASET"
echo "  Algorithm: $ALGORITHM"
echo "  ExpRoot:   $EXP_ROOT"
echo "  Constraint tag: $CONSTRAINT_TAG"
echo "=================================================="

mkdir -p "$EXP_ROOT"
if [ ! -f "$MANIFEST" ]; then
  echo "dataset,algorithm,k,run_id,start_time,log_file,constraint_tag" > "$MANIFEST"
fi

# Persist the exact constraint set that produced this run, keyed by tag —
# needed later by compute_real_preservation.py, independent of whatever
# constraints.jsonl happens to contain by the time that script runs.
mkdir -p "$EXP_ROOT/$CONSTRAINT_TAG"
cp "$CONSTRAINTS_JSONL" "$EXP_ROOT/$CONSTRAINT_TAG/constraints_used.jsonl"

mkdir -p "$PROJECT_ROOT/logs"
LOG="$PROJECT_ROOT/logs/reasoning_dblp_whole_backup.log"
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
  --conf "spark.driver.extraJavaOptions=-Dshiner.mode=whole_dataset -Dshiner.experimentsRoot=$EXP_ROOT -Dconfig.file=$CONF_FILE" \
  "$JAR" \
  >> "$LOG" 2>&1

STATUS=$?

RUN_ID=$(grep "Creating new experiment run\|Reusing existing experiment run" "$LOG" 2>/dev/null | head -1 | grep -oE "run_[0-9_]+" || echo "unknown")

echo "$DATASET,$ALGORITHM,whole,$RUN_ID,$START_TIME,$LOG,$CONSTRAINT_TAG" >> "$MANIFEST"

if [ $STATUS -ne 0 ]; then
  echo "[ERROR] whole_dataset run failed with status $STATUS — check $LOG"
else
  echo "[OK] whole_dataset completed — run_id=$RUN_ID"
fi

echo "  [cleanup] Freeing disk ..."
rm -rf /mnt/fast/spark-tmp/blockmgr-* 2>/dev/null || true
rm -rf /mnt/fast/spark-tmp/spark-* 2>/dev/null || true
# NOTE: reasoning_shiner/ itself must NEVER be rm -rf'd — the project root's
# reasoning_shiner is a symlink to this directory, and later stages need it
# to still exist.

echo ""
echo "=================================================="
echo "  WHOLE-GRAPH REASONING COMPLETE [BACKUP RUN]"
echo "  Manifest:  $MANIFEST"
echo "=================================================="

echo "  Generating Excel + plots..."
python3 "$PROJECT_ROOT/export_results_excel.py" --dataset "$DATASET" --algorithm "$ALGORITHM" --exp-root "$EXP_ROOT" --constraint-tag "$CONSTRAINT_TAG"
echo "  Done."
