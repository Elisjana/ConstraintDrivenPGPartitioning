#!/bin/bash
set -euo pipefail
cd "$PROJECT_ROOT"

if [ $# -ne 8 ]; then
  echo "usage: run_partitioning.sh <DATASET> <CONSTRAINTS_FILE> <ANNOTATION_DIR> <HDFS_ANNOTATION_DIR> <HDFS_PARTITIONS_DIR> <HDFS_SCRATCH_DIR> <PARTITIONING_DIR> <K_VALUES>"
  exit 1
fi

DATASET=$1
CONSTRAINTS_FILE=$2
ANNOTATION_DIR=$3
HDFS_ANNOTATION_DIR=$4
HDFS_PARTITIONS_DIR=$5
HDFS_SCRATCH_DIR=$6
PARTITIONING_DIR=$7
K_VALUES=$8
DATASET_LOWER=$(echo "$DATASET" | tr '[:upper:]' '[:lower:]')

"$HDFS_BIN" dfs -mkdir -p "$HDFS_ANNOTATION_DIR"
for f in nodes_annotated relations_annotated annotated_group_relations; do
  "$HDFS_BIN" dfs -put -f "$ANNOTATION_DIR/$f.parquet" "$HDFS_ANNOTATION_DIR/"
done

mkdir -p "$PARTITIONING_DIR" "$TMP_DIR"
cp "$CONSTRAINTS_FILE" "$PARTITIONING_DIR/constraints.jsonl"
for node in $CLUSTER_NODES; do
  ssh -o BatchMode=yes "$SSH_USER@$node" "mkdir -p $PARTITIONING_DIR"
  scp -q "$CONSTRAINTS_FILE" "$SSH_USER@$node:$PARTITIONING_DIR/constraints.jsonl"
done

export SPARK_HOME=$SPARK3_HOME
export JAVA_HOME=$JAVA11_HOME
export _JAVA_OPTIONS="-Djava.io.tmpdir=$TMP_DIR"

OPTS="-Dconfig.file=conf/application.conf -DprojectRoot=$PROJECT_ROOT"
OPTS+=" -DactiveDataset=$DATASET -DactiveDatasetLower=$DATASET_LOWER"
OPTS+=" -DsparkParquet.master=$SPARK3_MASTER"
OPTS+=" -Dkahip.kaffpaPath=$KAFFPA -Dkahip.checkerPath=$KAHIP_GRAPH_CHECKER"
OPTS+=" -Dpaths.jsonConstraints=$PARTITIONING_DIR/constraints.jsonl -Dpaths.rootDir=$PARTITIONING_DIR"
OPTS+=" -Dpaths.distributedInputDir=$HDFS_ANNOTATION_DIR"
OPTS+=" -Dpaths.distributedOutputDir=$HDFS_PARTITIONS_DIR"
OPTS+=" -Dpaths.distributedIntermediateDir=$HDFS_SCRATCH_DIR"

for K in ${K_VALUES//,/ }; do
  echo "k=$K"
  "$SPARK3_HOME/bin/spark-submit" \
    --class partitioningModule.MainPartitioner \
    --master "$SPARK3_MASTER" \
    --deploy-mode client \
    --driver-memory "$PARTITIONING_MEMORY" \
    --conf "spark.driver.host=$DRIVER_HOST" \
    --conf "spark.driver.bindAddress=$DRIVER_HOST" \
    --conf "spark.cores.max=$PARTITIONING_CORES" \
    --conf spark.executor.cores=1 \
    --conf spark.blacklist.enabled=true \
    --conf spark.blacklist.task.maxTaskAttemptsPerExecutor=1 \
    --conf spark.blacklist.application.maxFailedTasksPerExecutor=1 \
    --conf spark.io.compression.codec=lz4 \
    --conf spark.shuffle.compress=true \
    --conf spark.shuffle.mapStatus.compression.codec=lz4 \
    --conf spark.sql.codegen.wholeStage=false \
    --conf spark.driver.maxResultSize=8g \
    --conf "spark.local.dir=$TMP_DIR" \
    --conf spark.files.useFetchCache=false \
    --conf "spark.executor.extraJavaOptions=-Djava.io.tmpdir=$EXECUTOR_TMP_DIR -Dorg.xerial.snappy.tempdir=$EXECUTOR_TMP_DIR" \
    --conf spark.eventLog.enabled=false \
    --conf "spark.hadoop.fs.defaultFS=$HDFS_NAMENODE" \
    --conf spark.sql.sources.useV1SourceList=parquet,csv,json,orc,text \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.shuffle.partitions=64 \
    --conf spark.memory.fraction=0.8 \
    --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
    --conf "spark.driver.extraJavaOptions=$OPTS" \
    --files conf/application.conf \
    partitioningModule/target/scala-2.12/partitioningModule-assembly-0.1.0-SNAPSHOT.jar "$K"
done
