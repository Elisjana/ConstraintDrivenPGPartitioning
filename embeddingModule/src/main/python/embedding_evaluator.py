from pyspark.sql import Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from common import (input_paths, path_exists, list_subdirs, read_node_partitions, read_edges,
                    undirected, read_node_groups, read_group_relations, with_group_relation,
                    read_inferred, coeff_variation, write_csv)

NEGATIVE_RATIO = 1.0
MIN_NEGATIVES = 10

EVAL_SCHEMA = StructType([
    StructField("algorithm", StringType(), False),
    StructField("dataset", StringType(), False),
    StructField("k_requested", IntegerType(), False),
    StructField("partition_id", IntegerType(), False),
    StructField("precision", DoubleType(), False),
    StructField("recall", DoubleType(), False),
    StructField("f1", DoubleType(), False),
    StructField("auc_roc", DoubleType(), False),
    StructField("mrr", DoubleType(), False),
    StructField("cpr", DoubleType(), False),
    StructField("delta_edge_cut", DoubleType(), False),
    StructField("delta_imbalance", DoubleType(), False),
    StructField("intra_density", DoubleType(), False),
    StructField("violation_delta", DoubleType(), False),
    StructField("inferred_count", IntegerType(), False),
    StructField("holdout_count", IntegerType(), False),
    StructField("true_positive", IntegerType(), False),
])

CSV_COLUMNS = ["algorithm", "dataset", "k_requested",
               "reasoning_accuracy", "f1_mean", "auc_roc_mean",
               "constraint_preservation_ratio", "cpr_std",
               "violation_count", "violation_std",
               "edge_cut_ratio", "imbalance",
               "exec_time_ms", "exec_time_std", "total_time_ms"]

COSINE = "aggregate(zip_with(eu, ev, (x, y) -> x * y), 0D, (acc, x) -> acc + x)"


def as_dict(rows, key, *vals):
    return {r[key]: (r[vals[0]] if len(vals) == 1 else tuple(r[v] for v in vals)) for r in rows}


def edge_partition_stats(edges, nodes, groups, relations):
    pu = nodes.select(F.col("id").alias("u"), F.col("partitionId").alias("pu"))
    pv = nodes.select(F.col("id").alias("v"), F.col("partitionId").alias("pv"))
    e = edges.join(pu, "u", "left").join(pv, "v", "left") \
        .withColumn("pu", F.coalesce("pu", F.lit(-1))) \
        .withColumn("pv", F.coalesce("pv", F.lit(-2))) \
        .withColumn("cut", (F.col("pu") != F.col("pv")).cast("long"))
    e = with_group_relation(e, groups, relations) \
        .select("pu", "pv", "cut", F.col("mustNotLink").cast("long").alias("viol")).cache()

    g = e.agg(F.count("*").alias("n"), F.sum("cut").alias("cut"), F.sum("viol").alias("viol")).first()
    incident = e.select(F.col("pu").alias("part"), "cut", "viol").union(
        e.where(F.col("cut") == 1).select(F.col("pv").alias("part"), "cut", "viol"))
    per = as_dict(incident.groupBy("part").agg(
        F.count("*").alias("n"), F.sum("cut").alias("cut"), F.sum("viol").alias("viol")).collect(),
        "part", "n", "cut", "viol")
    intra = as_dict(e.where(F.col("cut") == 0).groupBy("pu").count().collect(), "pu", "count")
    e.unpersist()
    return (g["n"], g["cut"] or 0, g["viol"] or 0), per, intra


def read_parts(spark, base, prefix, leaf=""):
    dirs = [d + leaf for d in list_subdirs(spark, base) if d.rsplit("/", 1)[-1].startswith(prefix)]
    return spark.read.parquet(*dirs) if dirs else None


def score_pairs(pairs, emb):
    eu = emb.select(F.col("nodeId").alias("u"), F.col("embedding").alias("eu"))
    ev = emb.select(F.col("nodeId").alias("v"), F.col("embedding").alias("ev"))
    return pairs.join(eu, "u").join(ev, "v").withColumn("score", F.expr(COSINE)).drop("eu", "ev")


def sample_negatives(spark, emb, edges, targets, seed):
    w = Window.partitionBy("partitionId").orderBy(F.rand(seed))
    indexed = emb.select("nodeId", "partitionId").withColumn("idx", F.row_number().over(w) - 1)
    sizes = as_dict(indexed.groupBy("partitionId").count().collect(), "partitionId", "count")
    plan = [(p, int(t), int(sizes[p])) for p, t in targets.items() if sizes.get(p, 0) >= 2]
    if not plan:
        return None
    draws = spark.createDataFrame(plan, ["partitionId", "t", "n"]) \
        .withColumn("_", F.explode(F.sequence(F.lit(1), F.col("t")))) \
        .withColumn("i", F.floor(F.rand(seed) * F.col("n")).cast("int")) \
        .withColumn("j", F.floor(F.rand(seed + 1) * F.col("n")).cast("int"))
    a = indexed.select("partitionId", F.col("idx").alias("i"), F.col("nodeId").alias("a"))
    b = indexed.select("partitionId", F.col("idx").alias("j"), F.col("nodeId").alias("b"))
    pairs = draws.join(a, ["partitionId", "i"]).join(b, ["partitionId", "j"]) \
        .select("partitionId", F.least("a", "b").alias("u"), F.greatest("a", "b").alias("v")) \
        .where(F.col("u") != F.col("v")) \
        .join(edges, ["u", "v"], "left_anti")
    return pairs


def auc_per_partition(scored):
    g = scored.groupBy("partitionId", "score").agg(
        F.sum("label").alias("npos"), F.count("*").alias("cnt"))
    w = Window.partitionBy("partitionId").orderBy("score") \
        .rowsBetween(Window.unboundedPreceding, -1)
    g = g.withColumn("before", F.coalesce(F.sum("cnt").over(w), F.lit(0))) \
        .withColumn("avgRank", F.col("before") + (F.col("cnt") + 1) / 2.0)
    out = {}
    for r in g.groupBy("partitionId").agg(
            F.sum(F.col("npos") * F.col("avgRank")).alias("R"),
            F.sum("npos").alias("P"), F.sum("cnt").alias("T")).collect():
        p, n = r["P"], r["T"] - r["P"]
        out[r["partitionId"]] = (r["R"] - p * (p + 1) / 2.0) / (p * n) if p > 0 and n > 0 else 0.5
    return out


def evaluate_k(spark, dataset, source, k, algorithm, emb_out_dir, groups, relations, seed):
    nodes_tmpl, rels_tmpl = input_paths(dataset, source)
    nodes_path, rels_path = nodes_tmpl.format(k=k), rels_tmpl.format(k=k)
    k_dir = f"{emb_out_dir}/k{k}"
    if not path_exists(spark, nodes_path) or not path_exists(spark, k_dir):
        print(f"  Skipping k={k} -- files not found")
        return []

    nodes = read_node_partitions(spark, nodes_path).select("id", "partitionId").cache()
    edges = undirected(read_edges(spark, rels_path).select("src", "dst")).distinct().cache()

    part_sizes = as_dict(nodes.groupBy("partitionId").count().collect(), "partitionId", "count")
    imb_before = coeff_variation([float(v) for v in part_sizes.values()])
    g_before, inc_before, intra = edge_partition_stats(edges, nodes, groups, relations)

    raw = read_inferred(spark, k_dir)
    if raw is None:
        print(f"  No inferred edges for k={k} -- skipping evaluation")
        nodes.unpersist()
        edges.unpersist()
        return []
    inferred = undirected(raw, "srcId", "dstId").groupBy("u", "v").agg(
        F.max("similarityScore").alias("similarityScore"),
        F.first("partitionId").alias("partitionId"),
        F.first("inferredRelType").alias("inferredRelType")).cache()

    enriched = edges.union(inferred.select("u", "v")).distinct()
    g_after, inc_after, _ = edge_partition_stats(enriched, nodes, groups, relations)

    cpr_stats = as_dict(with_group_relation(inferred, groups, relations)
                        .withColumn("isCpr", (F.col("annotRel").isNotNull()
                                              & (F.col("annotRel") == F.col("inferredRelType"))).cast("long"))
                        .groupBy("partitionId").agg(F.count("*").alias("n"), F.sum("isCpr").alias("cpr"))
                        .collect(), "partitionId", "n", "cpr")
    imb_after = coeff_variation([float(n) for n, _ in cpr_stats.values()])

    holdout = read_parts(spark, f"{k_dir}/holdout", "part")
    tp, hold_n, mrr_sum, auc = {}, {}, {}, {}
    if holdout is None:
        print(f"  [WARN] no holdout/ for k={k} (Stage 1 run with holdoutRatio 0?) -- "
              f"precision/recall/F1/MRR are 0, AUC 0.5")
    else:
        holdout = holdout.select(F.col("srcId").alias("u"), F.col("dstId").alias("v"), "partitionId").cache()
        hold_n = as_dict(holdout.groupBy("partitionId").count().collect(), "partitionId", "count")
        tp = as_dict(inferred.join(holdout.select("u", "v"), ["u", "v"])
                     .groupBy("partitionId").count().collect(), "partitionId", "count")

        rank_w = Window.partitionBy("partitionId").orderBy(F.desc("similarityScore"), "u", "v")
        ranked = inferred.withColumn("rank", F.row_number().over(rank_w))
        mrr_sum = as_dict(ranked.join(holdout.select("u", "v"), ["u", "v"])
                          .groupBy("partitionId").agg(F.sum(1.0 / F.col("rank")).alias("rr")).collect(),
                          "partitionId", "rr")

        emb = read_parts(spark, k_dir, "partition", "/embeddings.parquet")
        if emb is not None:
            emb = emb.select("nodeId", "partitionId", "embedding").cache()
            pos = score_pairs(holdout, emb).select("partitionId", "score", F.lit(1).alias("label"))
            targets = {p: max(MIN_NEGATIVES, int(n * NEGATIVE_RATIO)) for p, n in hold_n.items()}
            neg_pairs = sample_negatives(spark, emb, edges, targets, seed + k)
            scored = pos if neg_pairs is None else pos.union(
                score_pairs(neg_pairs, emb).select("partitionId", "score", F.lit(0).alias("label")))
            auc = auc_per_partition(scored)
            emb.unpersist()

    rows = []
    for part_id in sorted(part_sizes):
        n_nodes = part_sizes[part_id]
        if n_nodes < 3:
            print(f"  [k={k} | part={part_id}] Too small -- skipping")
            continue
        inferred_count, cpr_count = cpr_stats.get(part_id, (0, 0))
        hold_count = hold_n.get(part_id, 0)
        t = tp.get(part_id, 0)
        fp, fn = inferred_count - t, hold_count - t
        precision = t / (t + fp) if t + fp > 0 else 0.0
        recall = t / (t + fn) if t + fn > 0 else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall > 0 else 0.0
        mrr = mrr_sum.get(part_id, 0.0) / hold_count if hold_count else 0.0
        cpr = cpr_count / inferred_count if inferred_count else 0.0

        max_possible = n_nodes * (n_nodes - 1) / 2
        density = (intra.get(part_id, 0) + inferred_count) / max_possible if max_possible else 0.0

        b_total, b_cut, b_viol = inc_before.get(part_id, (0, 0, 0))
        a_total, a_cut, a_viol = inc_after.get(part_id, (0, 0, 0))
        delta_ec = a_cut / max(1, a_total) - b_cut / max(1, b_total)
        viol_delta = float((a_viol or 0) - (b_viol or 0))
        part_auc = auc.get(part_id, 0.5)

        print(f"  [k={k} | part={part_id}] P={precision:.3f} R={recall:.3f} F1={f1:.3f} "
              f"AUC={part_auc:.3f} CPR={cpr:.3f} ΔEC={delta_ec:+.4f} density={density:.4f}")
        rows.append((algorithm, dataset, k, part_id, precision, recall, f1, float(part_auc), float(mrr),
                     cpr, delta_ec, imb_after - imb_before, density, viol_delta,
                     int(inferred_count), int(hold_count), int(t)))

    print(f"  [k={k}] ΔEC global={g_after[1] / max(1, g_after[0]) - g_before[1] / max(1, g_before[0]):+.4f}  "
          f"ΔImbalance={imb_after - imb_before:+.4f}  ΔViolations={g_after[2] - g_before[2]:+d}")

    for df in (nodes, edges, inferred) + ((holdout,) if holdout is not None else ()):
        df.unpersist()
    return rows


def run(spark, dataset, source, k_values, algorithm, emb_out_dir, out_csv, seed=42):
    print(f"\n[EmbeddingEvaluator] dataset={dataset}  algo={algorithm}")
    groups = read_node_groups(spark, dataset)
    relations = read_group_relations(spark, dataset)

    all_rows = []
    for k in k_values:
        print(f"\n{'=' * 56}\n[EmbeddingEvaluator] k={k}\n{'=' * 56}")
        all_rows.extend(evaluate_k(spark, dataset, source, k, algorithm, emb_out_dir,
                                   groups, relations, seed))

    if not all_rows:
        print("[EmbeddingEvaluator] No evaluation rows -- nothing written")
        return

    eval_dir = f"{emb_out_dir}/evaluation_results"
    eval_df = spark.createDataFrame(all_rows, EVAL_SCHEMA).cache()
    eval_df.write.mode("overwrite").parquet(f"{eval_dir}/eval_all_k.parquet")
    for k in k_values:
        eval_df.filter(F.col("k_requested") == k).write.mode("overwrite") \
            .parquet(f"{eval_dir}/eval_k{k}.parquet")

    agg = eval_df.groupBy("algorithm", "dataset", "k_requested").agg(
        F.avg("precision").alias("reasoning_accuracy"),
        F.avg("f1").alias("f1_mean"),
        F.avg("auc_roc").alias("auc_roc_mean"),
        F.avg("cpr").alias("constraint_preservation_ratio"),
        F.stddev("cpr").alias("cpr_std"),
        F.avg("violation_delta").alias("violation_count"),
        F.stddev("violation_delta").alias("violation_std"),
        F.avg("delta_edge_cut").alias("edge_cut_ratio"),
        F.avg("delta_imbalance").alias("imbalance"),
        F.lit(0.0).alias("exec_time_ms"),
        F.lit(0.0).alias("exec_time_std"),
        F.lit(0.0).alias("total_time_ms")).orderBy("k_requested")
    write_csv([r.asDict() for r in agg.collect()], CSV_COLUMNS, out_csv)
    print(f"\n[EmbeddingEvaluator] CSV written: {out_csv}")
    print(f"[EmbeddingEvaluator] Parquet written: {eval_dir}/eval_all_k.parquet")

    print("\n[EmbeddingEvaluator] Summary across all k and partitions:")
    print(f"  {'k':>4}  {'part':>5}  {'P':>6}  {'R':>6}  {'F1':>6}  {'AUC':>6}  {'CPR':>6}  "
          f"{'ΔEC':>8}  {'density':>8}")
    for r in all_rows:
        print(f"  {r[2]:4d}  {r[3]:5d}  {r[4]:6.3f}  {r[5]:6.3f}  {r[6]:6.3f}  {r[7]:6.3f}  "
              f"{r[9]:6.3f}  {r[10]:+8.4f}  {r[12]:8.4f}")
    eval_df.unpersist()
    print("\n[EmbeddingEvaluator] Done.")
