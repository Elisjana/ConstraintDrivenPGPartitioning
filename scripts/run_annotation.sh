#!/bin/bash
set -euo pipefail
cd "$PROJECT_ROOT"

if [ $# -ne 3 ]; then
  echo "usage: run_annotation.sh <DATASET> <CONSTRAINTS_FILE> <ANNOTATION_DIR>"
  exit 1
fi

DATASET=$1
CONSTRAINTS_FILE=$2
ANNOTATION_DIR=$3
DATASET_LOWER=$(echo "$DATASET" | tr '[:upper:]' '[:lower:]')

mkdir -p "$ANNOTATION_DIR/spark-conf" "$TMP_DIR"
cp -r "$SPARK3_HOME/conf/." "$ANNOTATION_DIR/spark-conf/"
if [ -f "$ANNOTATION_DIR/spark-conf/spark-env.sh" ]; then
  sed -i "s#^ *SPARK_LOCAL_DIRS=.*#SPARK_LOCAL_DIRS=$TMP_DIR#" "$ANNOTATION_DIR/spark-conf/spark-env.sh"
fi
export SPARK_CONF_DIR=$ANNOTATION_DIR/spark-conf
export SPARK_HOME=$SPARK3_HOME
export JAVA_HOME=$JAVA11_HOME

OPTS="-DactiveDataset=$DATASET -DactiveDatasetLower=$DATASET_LOWER -DprojectRoot=$PROJECT_ROOT"
OPTS+=" -Dneo4j.uri=$NEO4J_URI -Dneo4j.user=$NEO4J_USER -Dneo4j.pass=$NEO4J_PASSWORD"
OPTS+=" -Dpaths.jsonConstraints=$CONSTRAINTS_FILE"
OPTS+=" -Dpaths.output=$ANNOTATION_DIR -Dpaths.outputDir=$ANNOTATION_DIR"
OPTS+=" -Dannotation.match.gpmetisPath=$GPMETIS"
OPTS+=" -Dpaths.checkpointDir=$ANNOTATION_DIR/checkpoint -Djava.io.tmpdir=$TMP_DIR"

"$SPARK3_HOME/bin/spark-submit" \
  --class annotationModule.Main \
  --master "local[*]" \
  --jars external-jars/neo4j-connector-apache-spark_2.12-4.1.2_for_spark_3.jar \
  --driver-memory "$ANNOTATION_MEMORY" \
  --executor-memory "$ANNOTATION_MEMORY" \
  --conf spark.sql.shuffle.partitions=128 \
  --conf spark.driver.maxResultSize=4g \
  --conf spark.eventLog.enabled=false \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.autoBroadcastJoinThreshold=64m \
  --conf spark.sql.broadcastTimeout=600 \
  --conf spark.memory.fraction=0.8 \
  --conf spark.memory.storageFraction=0.3 \
  --conf "spark.local.dir=$TMP_DIR" \
  --conf "spark.driver.extraJavaOptions=$OPTS" \
  annotationModule/target/scala-2.12/annotationModule-assembly-0.1.0-SNAPSHOT.jar
