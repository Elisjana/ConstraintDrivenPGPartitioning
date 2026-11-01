#!/usr/bin/env python3
import math
import random
import time

import numpy as np
from pyspark.sql import Row, functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, ArrayType
from pyspark.ml.feature import Word2Vec

from common import (DEFAULT_REL, input_paths, path_exists, read_node_partitions, read_edges,
                    read_node_groups, read_group_relations, with_group_relation)

EMBEDDING_SCHEMA = StructType([
    StructField("nodeId", LongType(), False),
    StructField("partitionId", IntegerType(), False),
    StructField("k", IntegerType(), False),
    StructField("embedding", ArrayType(DoubleType()), False),
])

PAIR_SCHEMA = StructType([
    StructField("srcId", LongType(), False),
    StructField("dstId", LongType(), False),
    StructField("partitionId", IntegerType(), False),
    StructField("k", IntegerType(), False),
])

SCORED_SCHEMA = StructType(PAIR_SCHEMA.fields + [StructField("similarityScore", DoubleType(), False)])

TIMING_SCHEMA = StructType([
    StructField("k", IntegerType(), False),
    StructField("partitionId", IntegerType(), False),
    StructField("execTimeMs", LongType(), False),
    StructField("nodeCount", IntegerType(), False),
    StructField("inferredEdgeCount", IntegerType(), False),
])


class EmbeddingConfig:

    def __init__(self, dimensions=64, walk_length=30, num_walks=100, window=5, iterations=5,
                 threshold=0.85, p=1.0, q=1.0, max_pairs=500, min_nodes=3,
                 holdout_ratio=0.10, seed=42):
        self.dimensions = dimensions
        self.walk_length = walk_length
        self.num_walks = num_walks
        self.window = window
        self.iterations = iterations
        self.threshold = threshold
        self.p = p
        self.q = q
        self.max_pairs = max_pairs
        self.min_nodes = min_nodes
        self.holdout_ratio = holdout_ratio
        self.seed = seed


def l2_normalize(vec):
    norm = math.sqrt(sum(x * x for x in vec))
    if norm == 0.0:
        return [float(x) for x in vec]
    return [float(x) / norm for x in vec]


def candidate_pairs(node_id, adj, max_pairs, hub_fanout_cap=200):
    direct_all = adj.get(node_id, ())
    if len(direct_all) > hub_fanout_cap:
        direct_all = random.sample(direct_all, hub_fanout_cap)
    direct = set(direct_all)
    two_hop = []
    seen = set()
    for n in direct:
        for nn in adj.get(n, ()):
            if nn != node_id and nn not in direct and nn not in seen:
                seen.add(nn)
                two_hop.append(nn)
                if len(two_hop) >= max_pairs:
                    break
        if len(two_hop) >= max_pairs:
            break
    for v in two_hop[:max_pairs]:
        yield (node_id, v) if node_id < v else (v, node_id)


def random_walk(start, adj, walk_length, p, q, rng, hub_cap=100):
    walk = [start]
    prev = None
    cur = start
    for _ in range(walk_length - 1):
        nbrs = adj.get(cur, ())
        if not nbrs:
            break
        if len(nbrs) > hub_cap:
            nbrs = rng.sample(nbrs, hub_cap)
        if prev is None:
            nxt = nbrs[rng.randrange(len(nbrs))]
        else:
            prev_nbrs = adj.get(prev, ())
            if len(prev_nbrs) > hub_cap:
                prev_nbrs = rng.sample(list(prev_nbrs), hub_cap)
            prev_nbrs = set(prev_nbrs)
            weights = []
            for n in nbrs:
                if n == prev:
                    weights.append(1.0 / p)
                elif n in prev_nbrs:
                    weights.append(1.0)
                else:
                    weights.append(1.0 / q)
            total = sum(weights)
            r = rng.random() * total
            cum = 0.0
            nxt = nbrs[-1]
            for n, w in zip(nbrs, weights):
                cum += w
                if r <= cum:
                    nxt = n
                    break
        walk.append(nxt)
        prev, cur = cur, nxt
    return walk


def split_holdout(edges, own, ratio, rng):
    unique = sorted({(s, d) if s < d else (d, s) for s, d in edges if s != d})
    eligible = [i for i, (s, d) in enumerate(unique) if s in own and d in own]
    if ratio <= 0 or not eligible:
        return unique, []
    hold = set(rng.sample(eligible, max(1, int(len(eligible) * ratio))))
    train = [e for i, e in enumerate(unique) if i not in hold]
    return train, [unique[i] for i in sorted(hold)]


def write_inferred(spark, sc, rows, num_slices, k_dir, part_id, groups, relations):
    scored = spark.createDataFrame(sc.parallelize(rows, num_slices), SCORED_SCHEMA)
    typed = with_group_relation(scored, groups, relations, a="srcId", b="dstId") \
        .withColumn("inferredRelType", F.coalesce(F.col("annotRel"), F.lit(DEFAULT_REL))) \
        .select("srcId", "dstId", "partitionId", "k", "similarityScore", "inferredRelType") \
        .cache()
    for rel in sorted(r["inferredRelType"] for r in typed.select("inferredRelType").distinct().collect()):
        typed.filter(F.col("inferredRelType") == rel).write.mode("overwrite") \
            .parquet(f"{k_dir}/inferred_edges/by_relation/{rel}/part{part_id}.parquet")
    typed.unpersist()


def run_partition(spark, sc, k, part_id, node_ids, edges, cfg, k_dir, groups, relations):
    node_count = len(node_ids)
    print(f"[k={k} part={part_id}] {node_count} nodes, {len(edges)} edges")

    own = set(node_ids)
    rng = random.Random(cfg.seed * 1000003 + k * 1009 + part_id)
    train, holdout = split_holdout(edges, own, cfg.holdout_ratio, rng)
    print(f"[k={k} part={part_id}] {len(train)} training edges, {len(holdout)} held out")
    if holdout:
        spark.createDataFrame(sc.parallelize([(a, b, part_id, k) for a, b in holdout]), PAIR_SCHEMA) \
            .write.mode("overwrite").parquet(f"{k_dir}/holdout/part{part_id}.parquet")

    adj = {}
    for s, d in train:
        adj.setdefault(s, []).append(d)
        adj.setdefault(d, []).append(s)
    existing = set(train)

    adj_bc = sc.broadcast(adj)
    num_slices = max(1, min(sc.defaultParallelism, math.ceil(node_count / 50.0)))

    def gen_walks(chunk):
        chunk = list(chunk)
        adj_local = adj_bc.value
        rng_local = random.Random()
        out = []
        for _ in range(cfg.num_walks):
            for start in chunk:
                w = random_walk(start, adj_local, cfg.walk_length, cfg.p, cfg.q, rng_local)
                out.append(([str(x) for x in w],))
        return out

    t_walk = time.time()
    walks_rdd = sc.parallelize(node_ids, num_slices).mapPartitions(gen_walks)
    walks_df = walks_rdd.toDF(["walk"])
    walk_count = walks_df.count()
    print(f"[k={k} part={part_id}] {walk_count} walks ({time.time()-t_walk:.1f}s)")

    t_w2v = time.time()
    w2v = Word2Vec(vectorSize=cfg.dimensions, minCount=1, maxIter=cfg.iterations,
                    windowSize=cfg.window, numPartitions=num_slices,
                    inputCol="walk", outputCol="vector")
    model = w2v.fit(walks_df)

    vectors = {}
    for row in model.getVectors().collect():
        node = int(row["word"])
        if node in own:
            vectors[node] = l2_normalize(list(row["vector"]))
    print(f"[k={k} part={part_id}] {len(vectors)} embeddings ({time.time()-t_w2v:.1f}s)")

    t_write = time.time()
    emb_rows = [Row(nodeId=nid, partitionId=part_id, k=k, embedding=vec)
                for nid, vec in vectors.items()]
    spark.createDataFrame(sc.parallelize(emb_rows, num_slices), EMBEDDING_SCHEMA) \
        .write.mode("overwrite").parquet(f"{k_dir}/partition{part_id}/embeddings.parquet")
    print(f"[k={k} part={part_id}] embeddings written ({time.time()-t_write:.1f}s)")

    t_cand = time.time()
    pairs = set()
    for u in vectors:
        for a, b in candidate_pairs(u, adj, cfg.max_pairs):
            pair = (a, b) if a < b else (b, a)
            if pair not in existing and a in vectors and b in vectors:
                pairs.add(pair)
    print(f"[k={k} part={part_id}] {len(pairs)} candidate pairs ({time.time()-t_cand:.1f}s)")

    t_score = time.time()
    inferred_rows = []
    if pairs:
        node_order = list(vectors.keys())
        node_index = {nid: i for i, nid in enumerate(node_order)}
        vec_matrix = np.array([vectors[nid] for nid in node_order])

        pair_list = list(pairs)
        idx_a = np.array([node_index[a] for a, b in pair_list])
        idx_b = np.array([node_index[b] for a, b in pair_list])
        scores = np.einsum("ij,ij->i", vec_matrix[idx_a], vec_matrix[idx_b])

        for (a, b), score in zip(pair_list, scores):
            if score >= cfg.threshold:
                inferred_rows.append((a, b, part_id, k, float(score)))

    print(f"[k={k} part={part_id}] {len(inferred_rows)} inferred edges ({time.time()-t_score:.1f}s)")

    if inferred_rows:
        write_inferred(spark, sc, inferred_rows, num_slices, k_dir, part_id, groups, relations)

    adj_bc.unpersist()
    return len(vectors), len(inferred_rows)


def run(spark, dataset, source, k_values, cfg, out_dir):
    sc = spark.sparkContext
    nodes_tmpl, rels_tmpl = input_paths(dataset, source)
    groups = read_node_groups(spark, dataset)
    relations = read_group_relations(spark, dataset)

    for k in k_values:
        nodes_path = nodes_tmpl.format(k=k)
        rels_path = rels_tmpl.format(k=k)
        if not path_exists(spark, nodes_path):
            print(f"[Embeddings] Skipping k={k} -- {nodes_path} not found")
            continue

        print(f"\n{'=' * 64}\n[Embeddings] k={k}\n{'=' * 64}")
        k_dir = f"{out_dir}/k{k}"
        nodes_df = read_node_partitions(spark, nodes_path).cache()
        rels_df = read_edges(spark, rels_path).cache()

        part_ids = sorted(r["partitionId"] for r in nodes_df.select("partitionId").distinct().collect())
        print(f"[k={k}] partitions: {part_ids}")

        timing_rows = []
        for part_id in part_ids:
            t0 = time.time()
            node_ids = [r["id"] for r in
                        nodes_df.filter(nodes_df.partitionId == part_id).select("id").collect()]
            if len(node_ids) < cfg.min_nodes:
                print(f"[k={k} part={part_id}] {len(node_ids)} nodes -- too small, skipping")
                timing_rows.append((k, part_id, 0, len(node_ids), 0))
                continue
            edges = [(r["src"], r["dst"]) for r in
                     rels_df.filter(rels_df.partitionId == part_id).select("src", "dst").collect()]

            n_emb, n_inferred = run_partition(spark, sc, k, part_id, node_ids, edges, cfg,
                                              k_dir, groups, relations)
            elapsed_ms = int((time.time() - t0) * 1000)
            timing_rows.append((k, part_id, elapsed_ms, len(node_ids), n_inferred))
            print(f"[k={k} part={part_id}] done in {elapsed_ms}ms")

        spark.createDataFrame(timing_rows, TIMING_SCHEMA) \
            .write.mode("overwrite").parquet(f"{k_dir}/timing.parquet")
        print(f"[k={k}] timing.parquet written")

        nodes_df.unpersist()
        rels_df.unpersist()

    print("\n[Embeddings] All k values complete.")
