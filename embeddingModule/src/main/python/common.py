import csv
import math
import os

from pyspark.sql import SparkSession, functions as F

PROJECT_ROOT = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
HDFS_NAMENODE = "139.91.183.79:9000"
SOURCES = ("cappg", "kahip", "metis")
DEFAULT_REL = "INFERRED_SIMILAR"
MUST_NOT_LINK = "MUST_NOT_LINK"



def input_paths(dataset, source):
    if source == "cappg":
        base = f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/PARTITIONED_RESULTS/partitioning_output"
        if not os.path.isdir(base):
            base = f"hdfs://{HDFS_NAMENODE}/user/yelisjana/DISTRIBUTED_OUTPUT/{dataset}/output/neo4jExport"
    else:
        base = (f"hdfs://{HDFS_NAMENODE}/user/yelisjana/DISTRIBUTED_OUTPUT/"
                f"{dataset}_{source.upper()}_BASELINE/output/neo4jExport")
    return f"{base}/nodes_final_k{{k}}.parquet", f"{base}/relations_final_k{{k}}.parquet"


def output_dir(dataset, source):
    if source == "cappg":
        return f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/PARTITIONED_RESULTS/embedding_output"
    return (f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/BASELINES/PARTITIONED_GRAPH/"
            f"{source.upper()}/{dataset}_baseline/embedding_output")


def annotation_dir(dataset):
    return f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/PARTITIONED_RESULTS/annotation_output"



def build_spark(app_name):
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.kryo.registrationRequired", "false") \
        .config("spark.sql.autoBroadcastJoinThreshold", "536870912") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.driver.maxResultSize", "10g") \
        .config("spark.sql.parquet.mergeSchema", "false") \
        .config("spark.sql.parquet.filterPushdown", "true") \
        .config("spark.hadoop.parquet.enable.summary.metadata", "false") \
        .config("spark.sql.shuffle.partitions", "400") \
        .config("spark.default.parallelism", "64") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    here = os.path.dirname(os.path.abspath(__file__))
    for name in sorted(os.listdir(here)):
        if name.endswith(".py"):
            spark.sparkContext.addPyFile(os.path.join(here, name))
    return spark


def _fs_path(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p, p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def path_exists(spark, path):
    p, fs = _fs_path(spark, path)
    return fs.exists(p)


def list_subdirs(spark, path):
    p, fs = _fs_path(spark, path)
    if not fs.exists(p):
        return []
    return sorted(s.getPath().toString() for s in fs.listStatus(p) if s.isDirectory())



def read_node_partitions(spark, nodes_path):
    return spark.read.parquet(nodes_path).select(
        F.col("id").cast("long").alias("id"),
        F.col("partition").cast("int").alias("partitionId"),
        F.col("label"))


def read_edges(spark, rels_path):
    return spark.read.parquet(rels_path).select(
        F.col("fromId").cast("long").alias("src"),
        F.col("toId").cast("long").alias("dst"),
        F.col("partition").cast("int").alias("partitionId"))


def undirected(df, a="src", b="dst"):
    return df.select(F.least(a, b).alias("u"), F.greatest(a, b).alias("v"), *[
        c for c in df.columns if c not in (a, b)]).where(F.col("u") != F.col("v"))


def read_node_groups(spark, dataset):
    path = f"{annotation_dir(dataset)}/nodes_annotated.parquet"
    if not path_exists(spark, path):
        print(f"[common] WARN {path} not found -- group-based metrics (CPR, violations) will be 0")
        return None
    return spark.read.parquet(path).select(
        F.col("node_ID").cast("long").alias("nodeId"), F.col("g_group").alias("group"))


def read_group_relations(spark, dataset):
    path = f"{annotation_dir(dataset)}/annotated_group_relations.parquet"
    if not path_exists(spark, path):
        print(f"[common] WARN {path} not found -- group-based metrics (CPR, violations) will be 0")
        return None
    raw = spark.read.parquet(path).select("groupA", "groupB", F.col("rel_Type").alias("rel"))
    both = raw.union(raw.select(F.col("groupB").alias("groupA"), F.col("groupA").alias("groupB"), "rel"))
    return both.groupBy("groupA", "groupB").agg(
        F.first(F.when(F.col("rel") != MUST_NOT_LINK, F.col("rel")), ignorenulls=True).alias("annotRel"),
        F.max((F.col("rel") == MUST_NOT_LINK).cast("int")).alias("mustNotLink"))


def with_group_relation(df, groups, relations, a="u", b="v"):
    if groups is None or relations is None:
        return df.withColumn("annotRel", F.lit(None).cast("string")).withColumn("mustNotLink", F.lit(0))
    ga = groups.select(F.col("nodeId").alias(a), F.col("group").alias("_ga"))
    gb = groups.select(F.col("nodeId").alias(b), F.col("group").alias("_gb"))
    rel = relations.select(F.col("groupA").alias("_ga"), F.col("groupB").alias("_gb"),
                           "annotRel", "mustNotLink")
    return df.join(ga, a, "left").join(gb, b, "left") \
        .join(rel, ["_ga", "_gb"], "left") \
        .withColumn("mustNotLink", F.coalesce("mustNotLink", F.lit(0))) \
        .drop("_ga", "_gb")


def read_inferred(spark, k_dir):
    rel_dirs = list_subdirs(spark, f"{k_dir}/inferred_edges/by_relation")
    if not rel_dirs:
        return None
    return spark.read.parquet(*[f"{d}/part*.parquet" for d in rel_dirs]).select(
        F.col("srcId").cast("long"), F.col("dstId").cast("long"),
        F.col("partitionId").cast("int"), F.col("k").cast("int"),
        F.col("similarityScore").cast("double"), F.col("inferredRelType").cast("string"))



def pop_std(values):
    if len(values) < 2:
        return 0.0
    mean = sum(values) / len(values)
    return math.sqrt(sum((v - mean) ** 2 for v in values) / len(values))


def coeff_variation(values):
    if len(values) < 2:
        return 0.0
    mean = sum(values) / len(values)
    return pop_std(values) / mean if mean > 0 else 0.0


def write_csv(rows, columns, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c) for c in columns})
