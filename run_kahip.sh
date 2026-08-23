set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH

SPARK_HOME="/home/spark/spark-3.0.0-bin-hadoop3.2"
export PATH=$SPARK_HOME/bin:$PATH

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
JAR="$PROJECT_ROOT/pgpartitioner/target/scala-2.12/pgpartitioner-assembly-0.1.0-SNAPSHOT.jar"
CONF_FILE="$PROJECT_ROOT/conf/application.conf"
DATA_DIR="$PROJECT_ROOT/data"
LOGS_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOGS_DIR"

export _JAVA_OPTIONS="-Djava.io.tmpdir=/mnt/fast/spark-tmp"
export SPARK_LOCAL_DIRS=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp
mkdir -p /mnt/fast/spark-tmp /mnt/slow/home/yelisjana/spark-tmp

if [ ! -f "$JAR" ]; then
  echo "ERROR: JAR not found at $JAR"
  echo "Run: bash run_java11.sh 'pgpartitioner/assembly'"
  exit 1
fi


if [ -f "$DATA_DIR/coarsened.graph" ]; then
  echo ""
  echo "WARNING: $DATA_DIR/coarsened.graph already exists."
  echo "This is from a previous dataset run (likely LDBC)."
  echo "If you are running on a NEW dataset, delete the data/ directory first:"
  echo ""
  echo "  rm -rf $DATA_DIR"
  echo ""
  read -rp "Delete data/ now and re-coarsen? [y/N] " answer
  if [[ "$answer" =~ ^[Yy]$ ]]; then
    rm -rf "$DATA_DIR"
    echo "[OK] data/ deleted — will re-coarsen from CORDIS annotated data."
  else
    echo "[INFO] Keeping existing data/. Coarsening step will be SKIPPED."
    echo "[INFO] Only KaHIP partitioning + uncoarsening will run."
  fi
  echo ""
fi



if [ $# -eq 0 ]; then
  K_VALUES=(4)
else
  K_VALUES=("$@")
fi

echo "════════════════════════════════════════════════════"
echo "  KaHIP Annotated Partitioning"
echo "  Dataset:  CORDIS (from application.conf)"
echo "  K values: ${K_VALUES[*]}"
echo "  JAR:      $JAR"
echo "════════════════════════════════════════════════════"

for K in "${K_VALUES[@]}"; do
  echo ""
  echo "────────────────────────────────────────────────────"
  echo "  Running K = $K"
  echo "────────────────────────────────────────────────────"

  $SPARK_HOME/bin/spark-submit \
    --class pgpartitioner.MainPartitioner \
    --master local[*] \
    --deploy-mode client \
    --driver-memory 60g \
    --conf "spark.driver.maxResultSize=8g" \
    --conf "spark.local.dir=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp" \
    --conf "spark.eventLog.enabled=false" \
    --conf "spark.hadoop.fs.defaultFS=file:///" \
    --conf "spark.sql.sources.useV1SourceList=parquet,csv,json,orc,text" \
    --conf "spark.sql.adaptive.enabled=true" \
    --conf "spark.sql.shuffle.partitions=64" \
    --conf "spark.memory.fraction=0.8" \
    --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
    --conf "spark.driver.extraJavaOptions=-Dconfig.file=$CONF_FILE" \
    --files "$CONF_FILE" \
    "$JAR" "$K" 2>&1 | tee "$LOGS_DIR/run_kahip_k${K}.log"

  echo ""
  echo "[done] K=$K — output: output/neo4jExport/nodes_final_k${K}.parquet"
done

echo ""
echo "════════════════════════════════════════════════════"
echo "  ALL K values done: ${K_VALUES[*]}"
echo "  Parquets written to: output/neo4jExport/"
echo "  Partition metrics:   output/partitioner-viz/stats/"
echo "════════════════════════════════════════════════════"
