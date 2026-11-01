#!/bin/bash
set -euo pipefail
cd "$PROJECT_ROOT"

if [ $# -ne 6 ]; then
  echo "usage: run_reasoning.sh <DATASET> <CONSTRAINTS_FILE> <HDFS_PARTITIONS_DIR> <REASONING_DIR> <LOG_DIR> <K_VALUES>"
  exit 1
fi

DATASET=$1
CONSTRAINTS_FILE=$2
HDFS_PARTITIONS_DIR=$3
REASONING_DIR=$4
LOG_DIR=$5
K_VALUES=$6

mkdir -p "$REASONING_DIR" "$LOG_DIR"
for node in $CLUSTER_NODES; do
  ssh -o BatchMode=yes "$SSH_USER@$node" "mkdir -p $REASONING_DIR $TMP_DIR"
  scp -q conf/application.conf "$SSH_USER@$node:$REASONING_DIR/application.conf"
  scp -q "$CONSTRAINTS_FILE" "$SSH_USER@$node:$REASONING_DIR/constraints.jsonl"
done

export SPARK_HOME=$SPARK24_HOME
export JAVA_HOME=$JAVA8_HOME
export PATH=$JAVA_HOME/bin:$PATH

JOBS=()
for K in ${K_VALUES//,/ }; do
  for (( p=0; p<K; p++ )); do
    OPTS="-Dconfig.file=$REASONING_DIR/application.conf -DprojectRoot=$PROJECT_ROOT -DactiveDataset=$DATASET"
    OPTS+=" -Dshiner.constraintsJsonl=$REASONING_DIR/constraints.jsonl"
    OPTS+=" -Dshiner.nodesFinalParquet=$HDFS_PARTITIONS_DIR/nodes_final_k$K.parquet"
    OPTS+=" -Dshiner.relsFinalParquet=$HDFS_PARTITIONS_DIR/relations_final_k$K.parquet"
    OPTS+=" -Dshiner.experimentsRoot=$REASONING_DIR -Dshiner.outDir=$REASONING_DIR/work"
    OPTS+=" -Dshiner.runId=k$K -Dshiner.distributedOnlyPartition=$p"
    OPTS+=" -Dshiner.forceLocalSparkMaster=local[$REASONING_CORES] -Dshiner.totalRamBudgetGb=16 -Dshiner.minHeapPerPartitionGb=8"
    OPTS+=" -Dshiner.submittedAtEpochMs=$(date +%s%3N) -Djava.io.tmpdir=$TMP_DIR"

    "$SPARK24_HOME/bin/spark-submit" \
      --class shinerModule.Main \
      --master "$SPARK24_MASTER" \
      --deploy-mode cluster \
      --driver-memory "$REASONING_MEMORY" \
      --driver-cores "$REASONING_CORES" \
      --conf spark.eventLog.enabled=false \
      --conf spark.ui.enabled=false \
      --conf spark.hadoop.fs.defaultFS=file:/// \
      --conf "spark.driver.extraJavaOptions=$OPTS" \
      "$SHINER_JAR_ON_NODES" > "$LOG_DIR/reasoning_k${K}_part$p.log" 2>&1
    if ! grep -q "Driver successfully submitted" "$LOG_DIR/reasoning_k${K}_part$p.log"; then
      echo "could not submit reasoning job k=$K partition=$p, see $LOG_DIR/reasoning_k${K}_part$p.log"
      exit 1
    fi
    JOBS+=("k$K/partition/k_$p")
  done
done

node_with_result() {
  for node in $CLUSTER_NODES; do
    if ssh -o BatchMode=yes "$SSH_USER@$node" "test -f $REASONING_DIR/runs/$1/metrics.json"; then
      echo "$node"
      return 0
    fi
  done
  return 1
}

echo "submitted ${#JOBS[@]} jobs, waiting for them to finish"
for job in "${JOBS[@]}"; do
  until node=$(node_with_result "$job"); do
    sleep 15
  done
  mkdir -p "$REASONING_DIR/runs/$job"
  rsync -a "$SSH_USER@$node:$REASONING_DIR/runs/$job/" "$REASONING_DIR/runs/$job/"
done

echo "reasoning results in $REASONING_DIR/runs"
