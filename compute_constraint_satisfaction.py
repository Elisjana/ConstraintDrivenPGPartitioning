#!/usr/bin/env python3
"""
Compute constraint SATISFACTION RATE: independently for the whole-graph run,
and independently for each individual partition, what percentage of LHS
matches have their RHS fully satisfied in that graph copy's own post-
reasoning state.

This is NOT a cross-run comparison (that's compute_real_preservation.py,
which asks "does the partitioned run reproduce what the whole graph found").
This asks a simpler, self-contained question per graph copy: "of everywhere
the rule should apply, how much of it is actually true after reasoning ran?"

Uses the same type-validation as compute_real_preservation.py (an inferred
edge only counts if its endpoints actually carry the node labels the
constraint's own definition requires), since the reasoning engine has been
observed to attach edges to mislabeled nodes.

Usage:
    python3 compute_constraint_satisfaction.py --dataset CORDIS --tag GGD_0014 \
        --exp-root reasoning_results_backup

Writes reasoning_results_backup/<tag>/constraint_satisfaction.json:
    {
      "whole": {"satisfied": N, "total": M, "percent": P},
      "per_k": {
        "2": {"partitions": {"0": {...}, "1": {...}}},
        ...
      }
    }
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
_VAR_PAT = re.compile(r'"var"\s*:\s*"([^"]+)"')
_LBL_PAT = re.compile(r'"label"\s*:\s*"([^"]+)"')
_SRC_PAT = re.compile(r'"src"\s*:\s*"([^"]+)"')
_DST_PAT = re.compile(r'"dst"\s*:\s*"([^"]+)"')


def _parse_side(segment: str):
    """Return ({var: label}, [(edgeLabel, srcVar, dstVar)]) for a lhs/rhs segment."""
    node_label = {}
    edges = []
    for o in _OBJ_PAT.findall(segment):
        if '"src"' in o and '"dst"' in o:
            l, s, d = _LBL_PAT.search(o), _SRC_PAT.search(o), _DST_PAT.search(o)
            if l and s and d:
                edges.append((l.group(1), s.group(1), d.group(1)))
        else:
            v, l = _VAR_PAT.search(o), _LBL_PAT.search(o)
            if v and l:
                node_label[v.group(1)] = l.group(1)
    return node_label, edges


def parse_constraints(constraints_path: Path):
    """Return [(id, lhs_nodes, lhs_edges, rhs_nodes, rhs_edges)]."""
    out = []
    with open(constraints_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            m = _ID_PAT.search(line)
            cid = m.group(1) if m else "unknown"
            lhs_idx, rhs_idx = line.find('"lhs"'), line.find('"rhs"')
            if lhs_idx < 0 or rhs_idx < 0:
                continue
            lhs_nodes, lhs_edges = _parse_side(line[lhs_idx:rhs_idx])
            rhs_nodes, rhs_edges = _parse_side(line[rhs_idx:])
            out.append((cid, lhs_nodes, lhs_edges, rhs_nodes, rhs_edges))
    return out


def read_node_labels_from_output(shiner_output_dir: str, node_labels_of_interest: set) -> dict:
    """id -> label, built from shiner_output's own per-label node folders (the
    true post-reasoning state, including any newly-created nodes) rather than
    just the original input — a label folder is a sibling of the edge-type
    folders under shiner_output, e.g. shiner_output/Journal/*.json."""
    labels = {}
    root = Path(shiner_output_dir)
    for label in node_labels_of_interest:
        d = root / label
        if not d.exists():
            continue
        for jf in d.glob("*.json"):
            try:
                recs = json.loads(jf.read_text())
            except (json.JSONDecodeError, OSError):
                continue
            for r in recs:
                # Node "id" comes back as a str in per-partition output but as
                # an int in whole-graph output (a real inconsistency in the
                # engine's own JSON serialization between the two modes) —
                # normalize to int here so lookups against edge fromId/toId
                # (always int) work regardless of which mode produced this
                # file. Without this cast, every partition-mode lookup fails
                # silently (dict key '123' != int 123), which looks exactly
                # like "every edge is mislabeled" but actually just means
                # "the label was never found at all."
                labels[int(r.get("id"))] = label
    return labels


def read_output_edges(shiner_output_dir: str, label: str) -> pd.DataFrame:
    d = Path(shiner_output_dir) / label
    if not d.exists():
        return pd.DataFrame(columns=["fromId", "toId"])
    frames = []
    for jf in d.glob("*.json"):
        try:
            recs = json.loads(jf.read_text())
        except (json.JSONDecodeError, OSError):
            continue
        if recs:
            frames.append(pd.DataFrame(recs)[["fromId", "toId"]])
    if not frames:
        return pd.DataFrame(columns=["fromId", "toId"])
    df = pd.concat(frames, ignore_index=True)
    # Same int/str inconsistency as node ids can in principle affect edge
    # endpoints too — force both columns to int so they always match the
    # (now-also-int) node_labels keys regardless of source mode.
    df["fromId"] = df["fromId"].astype("int64")
    df["toId"] = df["toId"].astype("int64")
    return df


def type_valid(edges_df: pd.DataFrame, node_labels: dict, expected_src: str, expected_dst: str) -> pd.DataFrame:
    if edges_df.empty:
        return edges_df
    from_label = edges_df["fromId"].map(node_labels.get)
    to_label = edges_df["toId"].map(node_labels.get)
    return edges_df[(from_label == expected_src) & (to_label == expected_dst)]


def match_pattern(edge_list, edge_data_by_label: dict) -> pd.DataFrame:
    """Chain-join a simple (non-cyclic) edge pattern into one DataFrame with
    one column per variable, one row per valid binding. Handles the star/path
    shapes seen in this project's constraints (edges sharing a common
    variable); a genuinely disconnected edge falls back to a cross join."""
    label0, s0, d0 = edge_list[0]
    df = edge_data_by_label.get(label0, pd.DataFrame(columns=["fromId", "toId"])).rename(
        columns={"fromId": s0, "toId": d0})
    bound = {s0, d0}

    for label, s, d in edge_list[1:]:
        e = edge_data_by_label.get(label, pd.DataFrame(columns=["fromId", "toId"]))
        if s in bound and d in bound:
            df = df.merge(e.rename(columns={"fromId": s, "toId": d}), on=[s, d])
        elif s in bound:
            df = df.merge(e.rename(columns={"fromId": s, "toId": d}), on=[s])
            bound.add(d)
        elif d in bound:
            df = df.merge(e.rename(columns={"toId": d, "fromId": s}), on=[d])
            bound.add(s)
        else:
            df = df.merge(e.rename(columns={"fromId": s, "toId": d}), how="cross")
            bound.update([s, d])
    return df


def compute_satisfaction(shiner_output_dir: str, lhs_nodes, lhs_edges, rhs_nodes, rhs_edges):
    """Returns (satisfied_count, total_count) for one graph copy (whole or
    one partition), checked against its own shiner_output."""
    all_node_labels_needed = set(lhs_nodes.values()) | set(rhs_nodes.values())
    node_labels = read_node_labels_from_output(shiner_output_dir, all_node_labels_needed)

    var_label = {**lhs_nodes, **rhs_nodes}
    edge_data = {}
    for (label, s, d) in lhs_edges + rhs_edges:
        raw = read_output_edges(shiner_output_dir, label)
        edge_data[label] = type_valid(raw, node_labels, var_label.get(s), var_label.get(d))

    if not lhs_edges:
        (var, label), = lhs_nodes.items()
        ids = [nid for nid, lbl in node_labels.items() if lbl == label]
        lhs_instances = pd.DataFrame({var: ids})
    else:
        lhs_instances = match_pattern(lhs_edges, edge_data)

    total = len(lhs_instances)
    if total == 0:
        return 0, 0

    if not rhs_edges:
        return total, total  # no RHS edges to check — degenerate, treat as satisfied

    rhs_bindings = match_pattern(rhs_edges, edge_data)
    shared_vars = [v for v in lhs_nodes if v in rhs_nodes
                   and v in lhs_instances.columns and v in rhs_bindings.columns]
    if not shared_vars or rhs_bindings.empty:
        return 0, total

    sat = lhs_instances.merge(rhs_bindings[shared_vars].drop_duplicates(), on=shared_vars, how="inner")
    satisfied = len(sat.drop_duplicates(subset=list(lhs_instances.columns)))
    return satisfied, total


def run_info(run_id: str, exp_root: Path, subpath: str) -> dict:
    p = exp_root / "runs" / run_id / subpath / "run_info.json"
    return json.loads(p.read_text()) if p.exists() else None


def evaluate_constraints(shiner_output_dir: str, constraints: list) -> dict:
    """For one graph copy (whole, or a single partition): evaluate every
    constraint independently as a binary pass/fail — a constraint counts as
    "preserved" here only if ALL of its LHS matches have their RHS satisfied
    (satisfied == total, zero gaps) — then roll that up into what fraction of
    the whole constraint set fully holds in this graph copy. E.g. with 10
    constraints and 2 fully satisfied here, that's 20%, matching how you'd
    read "20% of my rules hold in this partition"."""
    per_constraint = {}
    num_preserved = 0
    for (cid, lhs_n, lhs_e, rhs_n, rhs_e) in constraints:
        s, t = compute_satisfaction(shiner_output_dir, lhs_n, lhs_e, rhs_n, rhs_e)
        pct = (100.0 * s / t) if t else 0.0
        preserved = (t > 0) and (s == t)
        if preserved:
            num_preserved += 1
        per_constraint[cid] = {"satisfied": s, "total": t, "percent": round(pct, 2), "preserved": preserved}

    total_constraints = len(constraints)
    pct_constraints_preserved = (100.0 * num_preserved / total_constraints) if total_constraints else 0.0
    # numConstraintsPreserved/percentConstraintsPreserved is strict all-or-
    # nothing (a constraint only counts if EVERY LHS match is satisfied) —
    # with few constraints under test that collapses any real-but-imperfect
    # result (e.g. 93.7% of Journals satisfied) down to a misleading 0%.
    # averagePercentSatisfied reports the actual mean satisfaction rate
    # across constraints instead, so partial results stay visible.
    avg_pct_satisfied = (sum(c["percent"] for c in per_constraint.values()) / total_constraints) if total_constraints else 0.0
    return {
        "numConstraintsTotal": total_constraints,
        "numConstraintsPreserved": num_preserved,
        "percentConstraintsPreserved": round(pct_constraints_preserved, 2),
        "averagePercentSatisfied": round(avg_pct_satisfied, 2),
        "perConstraint": per_constraint,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--exp-root", default=str(BASE / "reasoning_results_backup"))
    args = parser.parse_args()

    exp_root = Path(args.exp_root)
    tag_dir = exp_root / args.tag
    constraints_path = tag_dir / "constraints_used.jsonl"
    manifest_path = exp_root / "multi_k_manifest.csv"

    if not constraints_path.exists():
        print(f"[ERROR] {constraints_path} not found.", file=sys.stderr)
        sys.exit(1)

    constraints = parse_constraints(constraints_path)
    print(f"[Satisfaction] Constraints for tag={args.tag}: {[c[0] for c in constraints]}")

    df = pd.read_csv(manifest_path)
    df = df[(df["dataset"] == args.dataset) & (df["constraint_tag"] == args.tag)]

    results = {"tag": args.tag, "dataset": args.dataset, "whole": {}, "per_k": {}}

    # ── Whole graph ──────────────────────────────────────────────────────
    whole_rows = df[df["k"] == "whole"]
    if not whole_rows.empty:
        whole_run_id = whole_rows.iloc[-1]["run_id"]
        info = run_info(whole_run_id, exp_root, "whole")
        if info:
            results["whole"] = evaluate_constraints(info["shinerOutputDir"], constraints)
            w = results["whole"]
            print(f"[Satisfaction] whole: avg satisfaction={w['averagePercentSatisfied']:.1f}% "
                  f"(strictly-fully-preserved: {w['numConstraintsPreserved']}/{w['numConstraintsTotal']})")

    # ── Each k, each individual partition ───────────────────────────────
    # Derive the K values actually present for this tag in the manifest,
    # instead of a fixed list — a fixed [2, 4, 8, 16] silently drops any
    # other K (e.g. 6, 10) that was swept for this tag.
    k_values = sorted(int(k) for k in df["k"].unique() if k != "whole")
    for k_val in k_values:
        k_rows = df[df["k"] == str(k_val)]
        if k_rows.empty:
            continue
        run_id = k_rows.iloc[-1]["run_id"]
        info = run_info(run_id, exp_root, "partition/total")
        if not info:
            continue
        work_base = info["shinerOutputDir"].rsplit("/part=", 1)[0]

        partitions = {}
        for p in range(k_val):
            part_shiner_dir = f"{work_base}/part={p}/shiner_output"
            if not Path(part_shiner_dir).exists():
                continue
            partitions[str(p)] = evaluate_constraints(part_shiner_dir, constraints)
            pp = partitions[str(p)]
            print(f"[Satisfaction] k={k_val} partition={p}: avg satisfaction={pp['averagePercentSatisfied']:.1f}% "
                  f"(strictly-fully-preserved: {pp['numConstraintsPreserved']}/{pp['numConstraintsTotal']})")

        results["per_k"][str(k_val)] = {"run_id": run_id, "partitions": partitions}

    out_path = tag_dir / "constraint_satisfaction.json"
    out_path.write_text(json.dumps(results, indent=2))
    print(f"[Satisfaction] Written: {out_path}")


if __name__ == "__main__":
    main()
