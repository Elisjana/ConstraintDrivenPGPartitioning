#!/bin/bash
# Step 5 — Reasoning (shinerModule)
# Reads activeDataset / mode / parquet paths from conf/application.conf.
# Switch mode in application.conf: mode = "per_partition" | "whole_dataset"
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH

export SPARK_HOME=/home/spark/spark-3.0.0-bin-hadoop3.2
export PATH=$SPARK_HOME/bin:$PATH

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
JAR="$PROJECT_ROOT/shinerModule/target/scala-2.12/shinerModule-assembly-0.1.0-SNAPSHOT.jar"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
LOGS_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOGS_DIR"

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp
mkdir -p /mnt/fast/spark-tmp

if [ ! -f "$JAR" ]; then
  echo "ERROR: JAR not found at $JAR"
  echo "Run: bash run_java11.sh 'shinerModule/assembly'"
  exit 1
fi

echo "────────────────────────────────────────────────────"
echo "[run] Reasoning — shinerModule"
echo "[run] JAR : $JAR"
echo "[run] CONF: $CONF_FILE"
echo "────────────────────────────────────────────────────"

$SPARK_HOME/bin/spark-submit \
  --class shinerModule.Main \
  --master local[*] \
  --deploy-mode client \
  --driver-memory 60g \
  --conf "spark.driver.maxResultSize=10g" \
  --conf "spark.local.dir=/mnt/fast/spark-tmp" \
  --conf "spark.eventLog.enabled=false" \
  --conf "spark.hadoop.fs.defaultFS=file:///" \
  --conf "spark.sql.sources.useV1SourceList=parquet,csv,json,orc,text" \
  --conf "spark.sql.adaptive.enabled=true" \
  --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
  --conf "spark.sql.shuffle.partitions=32" \
  --conf "spark.memory.fraction=0.8" \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  --files "$CONF_FILE" \
  "$JAR" 2>&1 | tee "$LOGS_DIR/run_shiner.log"

echo "────────────────────────────────────────────────────"
echo "[done] Reasoning output in: output/<dataset>/shiner_output/"
echo "[done] Infeasible GGDs logged in: output/<dataset>/infeasible_ggds.log"
echo "────────────────────────────────────────────────────"
