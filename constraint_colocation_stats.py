"""
Constraint co-location statistics.

For each GGD and each k, reports how many LHS pattern instances are fully
co-located within one partition vs. split across multiple partitions.

A pattern instance is checked by:
  1. Finding all edges in the graph matching each LHS edge type
  2. Joining to get the partition of src and dst
  3. For multi-edge patterns, joining on shared variables (the hub node)
     to find complete instances where ALL edges are intra-partition
"""

import json
import pandas as pd
import pyarrow.parquet as pq
from collections import defaultdict

ROOT        = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
CONSTRAINTS = f"{ROOT}/JsonOutput/cordis/v1/constraints.jsonl"
RELS_PATH   = f"{ROOT}/output/neo4jExport/relations_annotated.parquet"
K_VALUES    = [2, 4, 8, 16]

# ── Load GGDs ───────────────────────────────────────────────────────────────
ggds = []
with open(CONSTRAINTS) as f:
    for line in f:
        line = line.strip()
        if line:
            ggds.append(json.loads(line))

print(f"Loaded {len(ggds)} GGDs\n")

# ── Load edges once ──────────────────────────────────────────────────────────
print("Loading edges...")
rels = pq.read_table(RELS_PATH, columns=["src_ID", "dst_ID", "rel_Type"]).to_pandas()
rels["src_ID"] = rels["src_ID"].astype("int64")
rels["dst_ID"] = rels["dst_ID"].astype("int64")
print(f"  {len(rels):,} edges loaded\n")

# ── Per-k analysis ───────────────────────────────────────────────────────────
for k in K_VALUES:
    nodes_path = f"{ROOT}/output/neo4jExport/nodes_final_k{k}.parquet"
    nodes = pq.read_table(nodes_path, columns=["id", "partition"]).to_pandas()
    nodes["id"]        = nodes["id"].astype("int64")
    nodes["partition"] = nodes["partition"].astype("int32")

    # Edges enriched with src/dst partition
    e = rels.merge(nodes.rename(columns={"id": "src_ID", "partition": "src_part"}),
                   on="src_ID", how="inner")
    e = e.merge(nodes.rename(columns={"id": "dst_ID", "partition": "dst_part"}),
                on="dst_ID", how="inner")
    e["intra"] = e["src_part"] == e["dst_part"]

    # Index by edge type for fast lookup
    by_type = {t: grp for t, grp in e.groupby("rel_Type")}

    print("=" * 72)
    print(f"  k = {k}   ({k} partitions)")
    print("=" * 72)
    print(f"  {'GGD':<12}  {'LHS edges':<11}  {'Intra':<10}  {'Split':<10}  {'Co-loc%':>7}  {'Status'}")
    print("  " + "-" * 68)

    fully_colocated  = 0   # GGDs where ≥90% instances are intra
    mostly_colocated = 0   # 50–90%
    mostly_split     = 0   # <50%
    total_instances  = 0
    total_intra      = 0

    for g in ggds:
        ggd_id    = g["id"]
        lhs_edges = g["lhs"]["edges"]   # list of {var, label, src, dst}

        if not lhs_edges:
            continue

        # Build per-edge dataframes: one df per LHS edge with (src_var, dst_var, intra, partition)
        # We want to find complete pattern instances where ALL edges are intra-partition.
        # Strategy: join on the shared hub variable (the node that appears in most edges).

        # Find edge-type dfs and rename columns to variable names
        edge_dfs = []
        for le in lhs_edges:
            etype = le["label"]
            sv    = le["src"]   # variable name e.g. "n0"
            dv    = le["dst"]   # variable name e.g. "n1"
            if etype not in by_type:
                edge_dfs = []
                break
            df = by_type[etype][["src_ID", "dst_ID", "src_part", "dst_part", "intra"]].copy()
            df = df.rename(columns={
                "src_ID":   sv + "_id",
                "dst_ID":   dv + "_id",
                "src_part": sv + "_part",
                "dst_part": dv + "_part",
                "intra":    f"intra_{le['var']}"
            })
            edge_dfs.append((sv, dv, le["var"], df))

        if not edge_dfs:
            print(f"  {ggd_id:<12}  {'(no edges of matching type)':}")
            continue

        # If only one edge in LHS pattern
        if len(edge_dfs) == 1:
            _, _, _, df = edge_dfs[0]
            intra_col = [c for c in df.columns if c.startswith("intra_")][0]
            n_total = len(df)
            n_intra = int(df[intra_col].sum())
        else:
            # Join multiple edges on shared variables.
            # Find all variable ids across edges, join on matching variable ids.
            merged = edge_dfs[0][3].copy()
            joined_vars = {edge_dfs[0][0], edge_dfs[0][1]}

            for sv, dv, evar, df in edge_dfs[1:]:
                # Find the shared variable between merged and this df
                shared = None
                for v in [sv, dv]:
                    if v + "_id" in merged.columns:
                        shared = v
                        break
                if shared is None:
                    # No shared variable — cross product approximation not done; skip
                    merged = None
                    break

                intra_col = f"intra_{evar}"
                keep = [shared + "_id", intra_col]
                # Also keep the new variable id
                new_var = dv if shared == sv else sv
                if new_var + "_id" in df.columns:
                    keep.append(new_var + "_id")

                merged = merged.merge(df[keep], on=shared + "_id", how="inner")
                joined_vars.add(new_var)

            if merged is None or len(merged) == 0:
                print(f"  {ggd_id:<12}  (join failed — skipping)")
                continue

            intra_cols = [c for c in merged.columns if c.startswith("intra_")]
            # Instance is co-located only if ALL edges are intra-partition
            merged["all_intra"] = merged[intra_cols].all(axis=1)
            n_total = len(merged)
            n_intra = int(merged["all_intra"].sum())

        n_split = n_total - n_intra
        pct     = n_intra / n_total * 100 if n_total > 0 else 0.0

        if pct >= 90:
            status = "COLOCATED"
            fully_colocated += 1
        elif pct >= 50:
            status = "MIXED    "
            mostly_colocated += 1
        else:
            status = "SPLIT    "
            mostly_split += 1

        total_instances += n_total
        total_intra     += n_intra

        print(f"  {ggd_id:<12}  {n_total:<11,}  {n_intra:<10,}  {n_split:<10,}  {pct:>6.1f}%  {status}")

    print("  " + "-" * 68)
    overall_pct = total_intra / total_instances * 100 if total_instances > 0 else 0.0
    print(f"  {'TOTAL':<12}  {total_instances:<11,}  {total_intra:<10,}  {total_instances-total_intra:<10,}  {overall_pct:>6.1f}%")
    print()
    print(f"  GGD summary (k={k}):")
    print(f"    Fully co-located  (≥90%): {fully_colocated}")
    print(f"    Mixed             (50-90%): {mostly_colocated}")
    print(f"    Mostly split      (<50%): {mostly_split}")
    print()
