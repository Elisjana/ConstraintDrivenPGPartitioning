#!/usr/bin/env python3
"""
Compute REAL constraint preservation: for each partitioned run (k=2,4,8,16),
compare the actual newly-inferred edges against the whole-graph baseline —
not raw summed counts (which double-count edges independently re-inferred
by multiple partitions via ghost replication), but deduplicated identity
sets. A constraint is "preserved" for a given k only if every RHS edge type
it produces has zero edges present in the whole-graph's new-edge set but
absent from the (partition-deduplicated) new-edge set.

Usage:
    python3 compute_real_preservation.py --dataset CORDIS --tag GGD_0014 \
        --exp-root reasoning_results_backup

Reads reasoning_results_backup/<tag>/constraints_used.jsonl (the exact
constraint set that produced these runs — persisted by the reasoning
scripts) and reasoning_results_backup/multi_k_manifest.csv (to find the
whole/k run_ids for this tag), then reads each run's run_info.json for the
input parquet + shiner_output paths.

Writes reasoning_results_backup/<tag>/constraint_preservation.json.
"""

import argparse
import glob
import json
import re
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

BASE = Path("/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning")

_ID_PAT  = re.compile(r'"id"\s*:\s*"([^"]+)"')
_OBJ_PAT = re.compile(r'\{[^{}]*\}')
_LBL_PAT = re.compile(r'"label"\s*:\s*"([^"]+)"')


_VAR_PAT = re.compile(r'"var"\s*:\s*"([^"]+)"')
_SRC_PAT = re.compile(r'"src"\s*:\s*"([^"]+)"')
_DST_PAT = re.compile(r'"dst"\s*:\s*"([^"]+)"')


def parse_rhs_edge_labels(constraints_path: Path):
    """Return [(constraint_id, {rhs edge labels})] — mirrors the src/dst-key
    heuristic already used in shinerRunner.scala to tell edge objects (which
    have "src"/"dst") apart from node objects (which don't)."""
    out = []
    with open(constraints_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            m = _ID_PAT.search(line)
            cid = m.group(1) if m else "unknown"
            idx = line.find('"rhs"')
            if idx < 0:
                continue
            rhs_segment = line[idx:]
            edge_labels = set()
            for obj in _OBJ_PAT.findall(rhs_segment):
                if '"src"' in obj and '"dst"' in obj:
                    lm = _LBL_PAT.search(obj)
                    if lm:
                        edge_labels.add(lm.group(1))
            out.append((cid, edge_labels))
    return out


def parse_rhs_schema(constraints_path: Path):
    """Return {constraint_id: {edge_label: (expected_src_node_label, expected_dst_node_label)}}.

    The reasoning engine (external sHINer/gcore-interpreter JAR, no source
    available to patch) was found to sometimes ignore the RHS's own node-label
    requirements — e.g. attaching a "publishedIn" edge from a Project node
    when the constraint's own definition requires the source to be a Paper.
    This schema lets callers filter those type-invalid edges out before
    counting anything as a genuine inference."""
    out = {}
    with open(constraints_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            m = _ID_PAT.search(line)
            cid = m.group(1) if m else "unknown"
            idx = line.find('"rhs"')
            if idx < 0:
                continue
            rhs_segment = line[idx:]

            # var -> node label, from RHS node objects (no "src"/"dst" keys)
            var_label = {}
            for obj in _OBJ_PAT.findall(rhs_segment):
                if '"src"' in obj or '"dst"' in obj:
                    continue
                vm, lm = _VAR_PAT.search(obj), _LBL_PAT.search(obj)
                if vm and lm:
                    var_label[vm.group(1)] = lm.group(1)

            # edge label -> (expected src node label, expected dst node label)
            edge_schema = {}
            for obj in _OBJ_PAT.findall(rhs_segment):
                if '"src"' not in obj or '"dst"' not in obj:
                    continue
                lm, sm, dm = _LBL_PAT.search(obj), _SRC_PAT.search(obj), _DST_PAT.search(obj)
                if lm and sm and dm:
                    edge_schema[lm.group(1)] = (var_label.get(sm.group(1)), var_label.get(dm.group(1)))
            out[cid] = edge_schema
    return out


def load_node_labels(nodes_parquet_path: str, partition: int = None) -> dict:
    """Read {id: label} from a nodes parquet (single file or hive
    partition=N encoded directory)."""
    root = Path(nodes_parquet_path)
    if not root.exists():
        return {}
    if root.is_file():
        files = [root]
    elif partition is not None:
        part_dir = root / f"partition={partition}"
        files = list(part_dir.glob("*.parquet")) if part_dir.exists() else []
    else:
        files = list(root.rglob("*.parquet"))
    labels = {}
    for f in files:
        tbl = pq.read_table(str(f), columns=["id", "label"]).to_pandas()
        labels.update(zip(tbl["id"].tolist(), tbl["label"].tolist()))
    return labels


def filter_type_valid(pairs: set, node_labels: dict, expected_src: str, expected_dst: str) -> set:
    """Drop (fromId, toId) pairs whose endpoints don't actually have the node
    labels the constraint's RHS requires — filters out the reasoning engine's
    type-invalid matches rather than counting them as real inferences."""
    if expected_src is None and expected_dst is None:
        return pairs
    return {
        (f, t) for (f, t) in pairs
        if (expected_src is None or node_labels.get(f) == expected_src)
        and (expected_dst is None or node_labels.get(t) == expected_dst)
    }


def read_parquet_edge_pairs(parquet_root: str, label: str, partition: int = None) -> set:
    """Read {(fromId, toId)} for a given label. Handles both forms this
    project produces: a single .parquet file (nodes_whole/relations_whole,
    written via pq.write_table) and a Spark-written, hive partition=N
    encoded directory (relations_final_k*.parquet)."""
    root = Path(parquet_root)
    if not root.exists():
        return set()
    if root.is_file():
        files = [root]
    elif partition is not None:
        part_dir = root / f"partition={partition}"
        files = list(part_dir.glob("*.parquet")) if part_dir.exists() else []
    else:
        files = list(root.rglob("*.parquet"))
    pairs = set()
    for f in files:
        tbl = pq.read_table(str(f), columns=["fromId", "toId", "label"])
        df = tbl.to_pandas()
        df = df[df["label"] == label]
        pairs.update(zip(df["fromId"].tolist(), df["toId"].tolist()))
    return pairs


def read_shiner_output_edge_pairs(shiner_output_dir: str, label: str) -> set:
    """Read {(fromId, toId)} for a given label from shiner_output/<label>/*.json
    (JSON-array files, per shinerRunner.scala's writeJsonArrayStreaming)."""
    label_dir = Path(shiner_output_dir) / label
    if not label_dir.exists():
        return set()
    pairs = set()
    for jf in label_dir.glob("*.json"):
        try:
            recs = json.loads(jf.read_text())
        except (json.JSONDecodeError, OSError):
            continue
        for r in recs:
            if r.get("label") == label:
                pairs.add((r.get("fromId"), r.get("toId")))
    return pairs


def run_info(run_id: str, exp_root: Path, subpath: str) -> dict:
    p = exp_root / "runs" / run_id / subpath / "run_info.json"
    if not p.exists():
        return None
    return json.loads(p.read_text())


def new_edges_whole(run_id: str, exp_root: Path, label: str,
                     expected_src: str = None, expected_dst: str = None) -> set:
    info = run_info(run_id, exp_root, "whole")
    if not info:
        return set()
    input_edges = read_parquet_edge_pairs(info["edgesInputPath"], label)
    output_edges = read_shiner_output_edge_pairs(info["shinerOutputDir"], label)
    new = output_edges - input_edges
    if expected_src or expected_dst:
        node_labels = load_node_labels(info["nodesInputPath"])
        new = filter_type_valid(new, node_labels, expected_src, expected_dst)
    return new


def new_edges_partitioned_deduped(run_id: str, exp_root: Path, label: str, k: int,
                                   expected_src: str = None, expected_dst: str = None) -> set:
    info = run_info(run_id, exp_root, "partition/total")
    if not info:
        return set()
    edges_input_path = info["edgesInputPath"]
    nodes_input_path = info["nodesInputPath"]
    # run_info.json's shinerOutputDir is stored as ".../work/<run_id>/part=*"
    # (informational glob) — the real per-partition output lives one level
    # deeper, at ".../work/<run_id>/part=<p>/shiner_output".
    work_base = info["shinerOutputDir"].rsplit("/part=", 1)[0]
    new_union = set()
    for p in range(k):
        part_input = read_parquet_edge_pairs(edges_input_path, label, partition=p)
        part_output_dir = f"{work_base}/part={p}/shiner_output"
        part_output = read_shiner_output_edge_pairs(part_output_dir, label)
        part_new = part_output - part_input
        if expected_src or expected_dst:
            node_labels = load_node_labels(nodes_input_path, partition=p)
            part_new = filter_type_valid(part_new, node_labels, expected_src, expected_dst)
        new_union |= part_new
    return new_union


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--tag", required=True, help="constraint tag, e.g. GGD_0014")
    parser.add_argument("--exp-root", default=str(BASE / "reasoning_results_backup"))
    args = parser.parse_args()

    exp_root = Path(args.exp_root)
    tag_dir = exp_root / args.tag
    constraints_path = tag_dir / "constraints_used.jsonl"
    manifest_path = exp_root / "multi_k_manifest.csv"

    if not constraints_path.exists():
        print(f"[ERROR] {constraints_path} not found — was constraints_used.jsonl persisted for this tag?", file=sys.stderr)
        sys.exit(1)
    if not manifest_path.exists():
        print(f"[ERROR] {manifest_path} not found.", file=sys.stderr)
        sys.exit(1)

    constraints = parse_rhs_edge_labels(constraints_path)
    rhs_schema = parse_rhs_schema(constraints_path)
    print(f"[Preservation] Constraints for tag={args.tag}: {[c for c, _ in constraints]}")
    print(f"[Preservation] RHS type schema (edge -> expected src/dst node labels): {rhs_schema}")

    df = pd.read_csv(manifest_path)
    df = df[(df["dataset"] == args.dataset) & (df["constraint_tag"] == args.tag)]

    whole_rows = df[df["k"] == "whole"]
    if whole_rows.empty:
        print("[ERROR] No whole-graph run found for this tag in the manifest.", file=sys.stderr)
        sys.exit(1)
    whole_run_id = whole_rows.iloc[-1]["run_id"]

    results = {"tag": args.tag, "dataset": args.dataset, "whole_run_id": whole_run_id, "per_k": {}}

    # Derive the K values actually present for this tag in the manifest,
    # instead of a fixed list — a fixed [2, 4, 8, 16] silently drops any
    # other K (e.g. 6, 10) that was swept for this tag.
    k_values = sorted(int(k) for k in df["k"].unique() if k != "whole")
    for k_val in k_values:
        k_rows = df[df["k"] == str(k_val)]
        if k_rows.empty:
            continue
        run_id = k_rows.iloc[-1]["run_id"]
        print(f"[Preservation] k={k_val} run_id={run_id}")

        constraint_results = []
        num_preserved = 0
        for cid, edge_labels in constraints:
            missing_total = 0
            per_label = {}
            for label in edge_labels:
                exp_src, exp_dst = rhs_schema.get(cid, {}).get(label, (None, None))

                whole_new_raw = new_edges_whole(whole_run_id, exp_root, label)
                whole_new = new_edges_whole(whole_run_id, exp_root, label, exp_src, exp_dst)

                part_new_raw = new_edges_partitioned_deduped(run_id, exp_root, label, k_val)
                part_new = new_edges_partitioned_deduped(run_id, exp_root, label, k_val, exp_src, exp_dst)

                missing = whole_new - part_new
                per_label[label] = {
                    "expectedSrcLabel": exp_src,
                    "expectedDstLabel": exp_dst,
                    "wholeNewEdgesRaw": len(whole_new_raw),
                    "wholeNewEdgesTypeValid": len(whole_new),
                    "wholeNewEdgesTypeInvalidExcluded": len(whole_new_raw) - len(whole_new),
                    "partitionNewEdgesDedupedRaw": len(part_new_raw),
                    "partitionNewEdgesDedupedTypeValid": len(part_new),
                    "partitionNewEdgesTypeInvalidExcluded": len(part_new_raw) - len(part_new),
                    "missingEdges": len(missing),
                }
                missing_total += len(missing)
            preserved = missing_total == 0
            if preserved:
                num_preserved += 1
            constraint_results.append({
                "constraintId": cid,
                "rhsEdgeLabels": sorted(edge_labels),
                "preserved": preserved,
                "perLabel": per_label,
            })

        results["per_k"][str(k_val)] = {
            "run_id": run_id,
            "numConstraintsTotal": len(constraints),
            "numConstraintsPreserved": num_preserved,
            "constraints": constraint_results,
        }
        print(f"  -> {num_preserved}/{len(constraints)} constraints preserved")

    out_path = tag_dir / "constraint_preservation.json"
    out_path.write_text(json.dumps(results, indent=2))
    print(f"[Preservation] Written: {out_path}")


if __name__ == "__main__":
    main()
