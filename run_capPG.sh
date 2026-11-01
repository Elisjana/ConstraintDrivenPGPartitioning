#!/bin/bash
set -uo pipefail

DATASET="CORDIS"
K_VALUES="2,4,6,8,10"

export PROJECT_ROOT="<YOUR_PATH>/ConstraintDrivenPGPartitioning"

export JAVA8_HOME="<YOUR_PATH_TO_JAVA_8, e.g. /usr/lib/jvm/java-1.8.0-openjdk-amd64>"
export JAVA11_HOME="<YOUR_PATH_TO_JAVA_11, e.g. /usr/lib/jvm/java-11-openjdk-amd64>"
export SBT="<YOUR_PATH_TO_SBT, e.g. /usr/bin/sbt>"

export SPARK3_HOME="<YOUR_PATH>/spark-3.0.0-bin-hadoop3.2"
export SPARK3_MASTER="spark://<YOUR_SPARK_3_MASTER_HOST>:7077"
export SPARK24_HOME="<YOUR_PATH>/spark-2.4.6-bin-hadoop2.7"
export SPARK24_MASTER="spark://<YOUR_SPARK_2.4_MASTER_HOST>:<PORT>"

export HDFS_BIN="<YOUR_PATH_TO_HADOOP>/bin/hdfs"
export HDFS_NAMENODE="hdfs://<YOUR_NAMENODE_HOST>:9000"

export NEO4J_HOME="<YOUR_PATH>/neo4j-community-4.4.12"
export NEO4J_URI="bolt://localhost:<YOUR_BOLT_PORT>"
export NEO4J_USER="<YOUR_NEO4J_USER>"
export NEO4J_PASSWORD="<YOUR_NEO4J_PASSWORD>"

export KAFFPA="<YOUR_PATH_TO_KAHIP>/deploy/kaffpa"
export KAHIP_GRAPH_CHECKER="<YOUR_PATH_TO_KAHIP>/deploy/graph_checker"
export GPMETIS="<YOUR_PATH_TO_METIS>/bin/gpmetis"

export DRIVER_HOST="<YOUR_IP_OF_THIS_MACHINE>"
export CLUSTER_NODES="<YOUR_NODE_IP_1> <YOUR_NODE_IP_2> <YOUR_NODE_IP_3> <YOUR_NODE_IP_4>"
export SSH_USER="<YOUR_SSH_USER>"
export SHINER_JAR_ON_NODES="<YOUR_PATH_ON_EVERY_NODE>/shinerModule-assembly.jar"

export TMP_DIR="<YOUR_PATH_TO_A_LARGE_TEMP_FOLDER>"
export EXECUTOR_TMP_DIR="<YOUR_PATH_TO_A_LARGE_TEMP_FOLDER_ON_THE_WORKERS>"

export ANNOTATION_MEMORY="150G"
export PARTITIONING_MEMORY="60g"
export PARTITIONING_CORES="32"
export REASONING_MEMORY="8g"
export REASONING_CORES="8"

DATASET_DIR="<YOUR_PATH>/ConstraintDrivenPGPartitioning/datasets/CORDIS"
NEO4J_IMPORT_SCRIPT="<YOUR_PATH>/ConstraintDrivenPGPartitioning/scripts/neo4j_import/cordis_bulk_import.sh"

CONSTRAINTS_ROOT="<YOUR_PATH>/ConstraintDrivenPGPartitioning/constraints"
JSON_OUTPUT_ROOT="<YOUR_PATH>/ConstraintDrivenPGPartitioning/JsonOutput"
CONSTRAINTS_FILE="<YOUR_PATH>/ConstraintDrivenPGPartitioning/JsonOutput/cordis/v1/constraints.jsonl"

ANNOTATION_DIR="<YOUR_OUTPUT_PATH>/CORDIS/annotation"
PARTITIONING_DIR="<YOUR_OUTPUT_PATH>/CORDIS/partitioning"
REASONING_DIR="<YOUR_OUTPUT_PATH>/CORDIS/reasoning"
LOG_DIR="<YOUR_OUTPUT_PATH>/CORDIS/logs"

HDFS_ANNOTATION_DIR="hdfs://<YOUR_NAMENODE_HOST>:9000/<YOUR_HDFS_PATH>/CORDIS/annotation"
HDFS_SCRATCH_DIR="hdfs://<YOUR_NAMENODE_HOST>:9000/<YOUR_HDFS_PATH>/CORDIS/scratch"
HDFS_PARTITIONS_DIR="hdfs://<YOUR_NAMENODE_HOST>:9000/<YOUR_HDFS_PATH>/CORDIS/partitions"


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
