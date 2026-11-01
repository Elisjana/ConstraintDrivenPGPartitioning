
from pyspark.sql import functions as F

from common import (input_paths, path_exists, read_node_partitions, read_node_groups,
                    read_group_relations, with_group_relation, read_inferred,
                    pop_std, coeff_variation, write_csv)

COLUMNS = ["algorithm", "dataset", "k_requested",
           "exec_time_ms", "exec_time_std",
           "edge_cut_ratio", "imbalance",
           "violation_count", "violation_std",
           "constraint_preservation_ratio", "cpr_std",
           "reasoning_accuracy", "total_time_ms"]


def timing_stats(spark, k_dir):
    path = f"{k_dir}/timing.parquet"
    if not path_exists(spark, path):
        print(f"  [WARN] timing.parquet not found for {k_dir} -- using 0")
        return 0.0, 0.0, 0.0
    t = [float(r["execTimeMs"]) for r in spark.read.parquet(path).select("execTimeMs").collect()]
    mean = sum(t) / max(1, len(t))
    return sum(t), mean, pop_std(t)


def run(spark, dataset, source, k_values, algorithm, emb_out_dir, out_csv):
    print(f"\n[EmbeddingMetrics] Computing metrics for dataset={dataset}  algo={algorithm}")
    nodes_tmpl, _ = input_paths(dataset, source)
    groups = read_node_groups(spark, dataset)
    relations = read_group_relations(spark, dataset)

    rows = []
    for k in k_values:
        print(f"[EmbeddingMetrics] k={k} ...")
        k_dir = f"{emb_out_dir}/k{k}"
        if not path_exists(spark, k_dir):
            print(f"  [WARN] {k_dir} not found -- skipping k={k}")
            continue

        total_time, exec_mean, exec_std = timing_stats(spark, k_dir)

        inferred = read_inferred(spark, k_dir)
        if inferred is None:
            print(f"  [WARN] No inferred edges found for k={k} -- skipping")
            continue
        inferred = inferred.cache()
        total = inferred.count()
        print(f"  Total inferred edges: {total}")
        if total == 0:
            print(f"  [WARN] 0 inferred edges for k={k}")
            inferred.unpersist()
            continue

        nodes = read_node_partitions(spark, nodes_tmpl.format(k=k))
        src_part = nodes.select(F.col("id").alias("srcId"), F.col("partitionId").alias("srcPart"))
        dst_part = nodes.select(F.col("id").alias("dstId"), F.col("partitionId").alias("dstPart"))
        cross = inferred.join(src_part, "srcId", "left").join(dst_part, "dstId", "left") \
            .where(F.col("srcPart").isNotNull() & F.col("dstPart").isNotNull()
                   & (F.col("srcPart") != F.col("dstPart"))).count()
        edge_cut_ratio = cross / total

        tagged = with_group_relation(inferred, groups, relations, a="srcId", b="dstId") \
            .withColumn("isViol", F.col("mustNotLink").cast("double")) \
            .withColumn("isCpr", (F.col("annotRel").isNotNull()
                                  & (F.col("annotRel") == F.col("inferredRelType"))).cast("double"))
        per_part = tagged.groupBy("partitionId").agg(
            F.count("*").alias("cnt"), F.sum("isViol").alias("viol"), F.avg("isCpr").alias("cpr"),
            F.sum("isCpr").alias("cprCount")).collect()

        imbalance = coeff_variation([float(r["cnt"]) for r in per_part])
        viol_count = sum(r["viol"] for r in per_part)
        viol_std = pop_std([float(r["viol"]) for r in per_part])
        cpr = sum(r["cprCount"] for r in per_part) / total
        cpr_std = pop_std([float(r["cpr"]) for r in per_part])

        accuracy = inferred.agg(F.avg("similarityScore")).first()[0] or 0.0

        print(f"  [k={k}] edgeCutRatio={edge_cut_ratio}  imbalance={imbalance}  "
              f"violations={viol_count}  CPR={cpr}  accuracy={accuracy}")
        rows.append({"algorithm": algorithm, "dataset": dataset, "k_requested": k,
                     "exec_time_ms": exec_mean, "exec_time_std": exec_std,
                     "edge_cut_ratio": edge_cut_ratio, "imbalance": imbalance,
                     "violation_count": float(viol_count), "violation_std": viol_std,
                     "constraint_preservation_ratio": cpr, "cpr_std": cpr_std,
                     "reasoning_accuracy": accuracy, "total_time_ms": total_time})
        inferred.unpersist()

    if not rows:
        print("[EmbeddingMetrics] No rows collected -- CSV not written")
    else:
        write_csv(rows, COLUMNS, out_csv)
        print(f"[EmbeddingMetrics] Written: {out_csv}")
    print("[EmbeddingMetrics] Done.")
