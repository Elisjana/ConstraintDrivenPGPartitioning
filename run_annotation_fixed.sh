#!/bin/bash
# Fixed annotation runner: run_java11_annotation.sh invokes `java -cp jar`
# directly, but Spark is a "provided" dependency (not bundled in the
# assembly), so SparkSession classes are missing at runtime. Use
# spark-submit instead, same pattern as run_kahip.sh / run_java11_shiner.sh,
# but local (no remote scp deploy needed for --master local[*]).
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH

SPARK_HOME="/home/spark/spark-3.0.0-bin-hadoop3.2"
export PATH=$SPARK_HOME/bin:$PATH

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
JAR="$PROJECT_ROOT/annotationModule/target/scala-2.12/annotationModule-assembly-0.1.0-SNAPSHOT.jar"
NEO4J_CONNECTOR="$PROJECT_ROOT/external-jars/neo4j-connector-apache-spark_2.12-4.1.2_for_spark_3.jar"

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp
mkdir -p /mnt/fast/spark-tmp

if [ ! -f "$JAR" ]; then
  echo "ERROR: JAR not found at $JAR"
  exit 1
fi

echo "──────────────────────────────────────────────────────────"
echo "[run] Starting SemanticGroupAnnotation (via spark-submit)"
echo "[run] JAR : $JAR"
echo "──────────────────────────────────────────────────────────"

$SPARK_HOME/bin/spark-submit \
  --class annotationModule.Main \
  --master "local[*]" \
  --jars "$NEO4J_CONNECTOR" \
  --deploy-mode client \
  --driver-memory 100g \
  --executor-memory 100g \
  --conf "spark.sql.shuffle.partitions=256" \
  --conf "spark.driver.maxResultSize=4g" \
  --conf "spark.eventLog.enabled=false" \
  --conf "spark.sql.adaptive.enabled=true" \
  --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
  --conf "spark.sql.adaptive.skewJoin.enabled=true" \
  --conf "spark.sql.autoBroadcastJoinThreshold=64m" \
  --conf "spark.sql.broadcastTimeout=600" \
  --conf "spark.memory.fraction=0.8" \
  --conf "spark.memory.storageFraction=0.3" \
  --conf "spark.hadoop.fs.defaultFS=file:///" \
  "$JAR"

echo "──────────────────────────────────────────────────────────"
echo "[run] Done. Verify annotations in Neo4j:"
echo "      MATCH (n) WHERE n.gGroup IS NOT NULL"
echo "      RETURN n.gGroup, count(n) ORDER BY count(n) DESC"
echo "──────────────────────────────────────────────────────────"
