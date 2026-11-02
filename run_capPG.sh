#!/bin/bash
set -uo pipefail

DATASET="CORDIS"
K_VALUES="2,4,6,8,10"

export PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"

export JAVA8_HOME="/usr/lib/jvm/java-1.8.0-openjdk-amd64"
export JAVA11_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
export SBT="/usr/bin/sbt"

export SPARK3_HOME="/home/spark/spark-3.0.0-bin-hadoop3.2"
export SPARK3_MASTER="spark://139.91.183.79:7077"
export SPARK24_HOME="/mnt/slow/home/yelisjana/spark-2.4.6"
export SPARK24_MASTER="spark://139.91.183.76:7079"

export HDFS_BIN="/home/hdfs/hdfs/bin/hdfs"
export HDFS_NAMENODE="hdfs://139.91.183.79:9000"

export NEO4J_HOME="/mnt/slow/home/yelisjana/neo4j-community-4.4.12"
export NEO4J_URI="bolt://localhost:8687"
export NEO4J_USER="neo4j"
export NEO4J_PASSWORD="password"

export KAFFPA="/mnt/slow/home/yelisjana/tools/kahip/deploy/kaffpa"
export KAHIP_GRAPH_CHECKER="/mnt/slow/home/yelisjana/tools/kahip/deploy/graph_checker"
export GPMETIS="/mnt/slow/home/yelisjana/tools/metis/install/bin/gpmetis"

export DRIVER_HOST="139.91.183.76"
export CLUSTER_NODES="139.91.183.76 139.91.183.79 139.91.183.65 139.91.183.48"
export SSH_USER="yelisjana"
export SHINER_JAR_ON_NODES="/mnt/slow/home/yelisjana/shinerModule-assembly.jar"

export TMP_DIR="/mnt/slow/home/yelisjana/spark-tmp"
export EXECUTOR_TMP_DIR="/mnt/fast/spark-tmp/yelisjana"

export ANNOTATION_MEMORY="150G"
export PARTITIONING_MEMORY="60g"
export PARTITIONING_CORES="32"
export REASONING_MEMORY="8g"
export REASONING_CORES="8"

DATASET_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/datasets/CORDIS"
NEO4J_IMPORT_SCRIPT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/scripts/neo4j_import/cordis_bulk_import.sh"

CONSTRAINTS_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/constraints"
JSON_OUTPUT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/JsonOutput"
CONSTRAINTS_FILE="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/JsonOutput/cordis/v1/constraints.jsonl"

ANNOTATION_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/PIPELINE_OUTPUT/CORDIS/annotation"
PARTITIONING_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/PIPELINE_OUTPUT/CORDIS/partitioning"
REASONING_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/PIPELINE_OUTPUT/CORDIS/reasoning"
LOG_DIR="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/PIPELINE_OUTPUT/CORDIS/logs"

HDFS_ANNOTATION_DIR="hdfs://139.91.183.79:9000/user/yelisjana/capPG/CORDIS/annotation"
HDFS_SCRATCH_DIR="hdfs://139.91.183.79:9000/user/yelisjana/capPG/CORDIS/scratch"
HDFS_PARTITIONS_DIR="hdfs://139.91.183.79:9000/user/yelisjana/capPG/CORDIS/partitions"


for setting in "$PROJECT_ROOT" "$JAVA8_HOME" "$JAVA11_HOME" "$SBT" "$SPARK3_HOME" "$SPARK3_MASTER" \
               "$SPARK24_HOME" "$SPARK24_MASTER" "$HDFS_BIN" "$HDFS_NAMENODE" "$NEO4J_HOME" "$NEO4J_URI" \
               "$KAFFPA" "$KAHIP_GRAPH_CHECKER" "$GPMETIS" "$DRIVER_HOST" "$CLUSTER_NODES" "$SSH_USER" \
               "$SHINER_JAR_ON_NODES" "$TMP_DIR" "$EXECUTOR_TMP_DIR" "$DATASET_DIR" "$NEO4J_IMPORT_SCRIPT" \
               "$CONSTRAINTS_ROOT" "$JSON_OUTPUT_ROOT" "$CONSTRAINTS_FILE" "$ANNOTATION_DIR" "$PARTITIONING_DIR" \
               "$REASONING_DIR" "$LOG_DIR" "$HDFS_ANNOTATION_DIR" "$HDFS_SCRATCH_DIR" "$HDFS_PARTITIONS_DIR"; do
  if [[ $setting == *"<YOUR"* ]]; then
    echo "Please replace every <YOUR ...> value at the top of this file with your own setting first."
    exit 1
  fi
done

mkdir -p "$LOG_DIR"

echo "Dataset: $DATASET   k: $K_VALUES"

echo "Building the modules ..."
bash "$PROJECT_ROOT/scripts/build_modules.sh" \
  > "$LOG_DIR/build.log" 2>&1 || { echo "FAILED: build, see $LOG_DIR/build.log"; exit 1; }

echo "Running now the Neo4j import from $DATASET_DIR ..."
bash "$NEO4J_IMPORT_SCRIPT" "$DATASET_DIR" \
  > "$LOG_DIR/neo4j_import.log" 2>&1 || { echo "FAILED: neo4j import, see $LOG_DIR/neo4j_import.log"; exit 1; }

echo "Running now the constraint serialization (dataparserModule) ..."
bash "$PROJECT_ROOT/scripts/run_dataparser.sh" "$DATASET" "$CONSTRAINTS_ROOT" "$JSON_OUTPUT_ROOT" \
  > "$LOG_DIR/dataparser.log" 2>&1 || { echo "FAILED: dataparserModule, see $LOG_DIR/dataparser.log"; exit 1; }

echo "Running now the annotation process (annotationModule) ..."
bash "$PROJECT_ROOT/scripts/run_annotation.sh" "$DATASET" "$CONSTRAINTS_FILE" "$ANNOTATION_DIR" \
  > "$LOG_DIR/annotation.log" 2>&1 || { echo "FAILED: annotationModule, see $LOG_DIR/annotation.log"; exit 1; }

echo "Running now the partitioning process (partitioningModule) ..."
bash "$PROJECT_ROOT/scripts/run_partitioning.sh" "$DATASET" "$CONSTRAINTS_FILE" "$ANNOTATION_DIR" \
  "$HDFS_ANNOTATION_DIR" "$HDFS_PARTITIONS_DIR" "$HDFS_SCRATCH_DIR" "$PARTITIONING_DIR" "$K_VALUES" \
  > "$LOG_DIR/partitioning.log" 2>&1 || { echo "FAILED: partitioningModule, see $LOG_DIR/partitioning.log"; exit 1; }

echo "Running now the reasoning process (shinerModule) ..."
bash "$PROJECT_ROOT/scripts/run_reasoning.sh" "$DATASET" "$CONSTRAINTS_FILE" "$HDFS_PARTITIONS_DIR" "$REASONING_DIR" "$LOG_DIR" "$K_VALUES" \
  > "$LOG_DIR/reasoning.log" 2>&1 || { echo "FAILED: shinerModule, see $LOG_DIR/reasoning.log"; exit 1; }

echo "Done."
echo "  constraints : $CONSTRAINTS_FILE"
echo "  annotation  : $ANNOTATION_DIR"
echo "  partitions  : $HDFS_PARTITIONS_DIR"
echo "  reasoning   : $REASONING_DIR"
echo "  logs        : $LOG_DIR"
