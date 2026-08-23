#!/bin/bash
# Step 2 — Constraint Serialization (dataparserModule)
# Reads constraints from constraints/<activeDataset>/GGDs/*.txt
# Writes serialized JSONL to JsonOutput/<activeDatasetLower>/<activeVersion>/constraints.jsonl
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH

JAR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/dataparserModule/target/scala-2.12/dataparserModule-assembly-0.1.0-SNAPSHOT.jar"
LOGS_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/logs"
mkdir -p "$LOGS_DIR"

if [ ! -f "$JAR" ]; then
  echo "ERROR: JAR not found at $JAR"
  echo "Run: bash run_java11.sh 'dataparserModule/assembly'"
  exit 1
fi

echo "────────────────────────────────────────────────────"
echo "[run] Constraint Serialization — dataparserModule"
echo "[run] JAR: $JAR"
echo "────────────────────────────────────────────────────"

java \
  -Xms4g \
  -Xmx8g \
  -Duser.dir=/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/dataparserModule \
  -cp "$JAR" \
  dataparserModule.Main 2>&1 | tee "$LOGS_DIR/run_dataparser.log"

echo "────────────────────────────────────────────────────"
echo "[done] Check output in: JsonOutput/<dataset>/<version>/constraints.jsonl"
echo "────────────────────────────────────────────────────"
