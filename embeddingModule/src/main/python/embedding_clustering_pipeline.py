
import argparse
import os
import shutil
import subprocess
import tempfile
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from sklearn.cluster import MiniBatchKMeans
from sklearn.metrics import silhouette_score

PROJECT_ROOT = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
HDFS_BASE = "hdfs://139.91.183.79:9000/user/yelisjana/DISTRIBUTED_OUTPUT"
SOURCES = ("cappg", "kahip", "metis")



def whole_graph_paths(dataset):
    base = f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/WHOLE_GRAPH_RESULTS/annotation_output"
    return f"{base}/nodes_whole.parquet", f"{base}/relations_whole.parquet"


def partition_dir(dataset, source):
    if source == "cappg":
        local = f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/PARTITIONED_RESULTS/partitioning_output"
        if os.path.isdir(local):
            return local
        return f"{HDFS_BASE}/{dataset}/output/neo4jExport"
    return f"{HDFS_BASE}/{dataset}_{source.upper()}_BASELINE/output/neo4jExport"


def output_root(dataset, mode, p, q):
   
    return f"{PROJECT_ROOT}/DISTRIBUTED_OUTPUT/{dataset}/EMBEDDING_CLUSTERING/{mode}_p{p:g}_q{q:g}"



def hdfs_exists(path):
    return subprocess.run(["hdfs", "dfs", "-test", "-e", path],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def fetch(path, tmp_dir):
    if not path.startswith("hdfs://"):
        return path if os.path.exists(path) else None
    if not hdfs_exists(path):
        return None
    dest = os.path.join(tmp_dir, os.path.basename(path))
    subprocess.run(["hdfs", "dfs", "-get", path, dest], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return dest


def read_columns(path, columns):
    return ds.dataset(path, format="parquet", partitioning="hive").to_table(columns=columns)


def load_whole_graph(dataset):
    nodes_path, rels_path = whole_graph_paths(dataset)
    node_ids = read_columns(nodes_path, ["id"])["id"].to_numpy()
    rels = read_columns(rels_path, ["fromId", "toId"])
    return node_ids, rels["fromId"].to_numpy(), rels["toId"].to_numpy()


def load_partitioned_graph(dataset, source, k, tmp_dir):
    base = partition_dir(dataset, source)
    nodes_path = fetch(f"{base}/nodes_final_k{k}.parquet", tmp_dir)
    rels_path = fetch(f"{base}/relations_final_k{k}.parquet", tmp_dir)
    if nodes_path is None or rels_path is None:
        return None
    nodes = read_columns(nodes_path, ["id", "partition"])
    rels = read_columns(rels_path, ["fromId", "toId", "partition"])
    return (nodes["id"].to_numpy(), nodes["partition"].to_numpy().astype(np.int64),
            rels["fromId"].to_numpy(), rels["toId"].to_numpy(),
            rels["partition"].to_numpy().astype(np.int64))



def build_csr(node_ids, src, dst):
    order = np.sort(np.unique(node_ids))
    s = np.searchsorted(order, src)
    d = np.searchsorted(order, dst)
    s_ok = (s < len(order)) & (order[np.minimum(s, len(order) - 1)] == src)
    d_ok = (d < len(order)) & (order[np.minimum(d, len(order) - 1)] == dst)
    keep = s_ok & d_ok & (src != dst)
    s, d = s[keep].astype(np.int64), d[keep].astype(np.int64)
    keys = np.unique(np.concatenate([s * len(order) + d, d * len(order) + s]))
    heads = keys // len(order)
    indices = (keys % len(order)).astype(np.uint32)
    indptr = np.zeros(len(order) + 1, dtype=np.uint32)
    np.cumsum(np.bincount(heads, minlength=len(order)), out=indptr[1:])
    return order, indptr, indices


def alias_table_gb(indptr):
    
    deg = np.diff(indptr.astype(np.int64)).astype(np.float64)
    return float((deg ** 2).sum()) * 8 / 1e9


def train_embeddings(order, indptr, indices, cfg, seed):
    
    import numba
    from pecanpy.pecanpy import PreComp, SparseOTF

    deg = np.diff(indptr.astype(np.int64))
    has_edges = deg > 0
    if not has_edges.any():
        return np.empty(0, dtype=np.int64), np.empty((0, cfg.dimensions), dtype=np.float32)

    if cfg.mode == "precomp":
        need_gb = alias_table_gb(indptr)
        print(f"  precomputed alias tables need {need_gb:.1f} GB "
              f"(max degree {int(deg.max())}, limit --max-alias-gb {cfg.max_alias_gb:g})")
        if need_gb > cfg.max_alias_gb:
            raise SystemExit(
                f"ABORT: original Node2Vec precomputation needs {need_gb:.1f} GB of alias tables, "
                f"over --max-alias-gb {cfg.max_alias_gb:g}. Raise the limit if the node has the RAM, "
                f"or rerun with --mode sparseotf (same walk distribution, computed on the fly).")

    numba.set_num_threads(cfg.workers)
    cls = PreComp if cfg.mode == "precomp" else SparseOTF
    g = cls(p=cfg.p, q=cfg.q, workers=cfg.workers, verbose=False, random_state=seed)
    g.set_node_ids([str(i) for i in range(len(order))])
    g.indptr = indptr
    g.indices = indices
    g.data = np.ones(len(indices), dtype=np.float32)
    if cfg.mode == "precomp":
        g.preprocess_transition_probs()

    vecs = g.embed(dim=cfg.dimensions, num_walks=cfg.num_walks, walk_length=cfg.walk_length,
                   window_size=cfg.window, epochs=cfg.epochs).astype(np.float32)
    vecs = vecs[has_edges]
    norms = np.linalg.norm(vecs, axis=1, keepdims=True)
    return order[has_edges], vecs / np.where(norms == 0, 1, norms)


def save_embeddings(path, node_ids, vecs, partition_ids=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    cols = {"nodeId": pa.array(node_ids, pa.int64())}
    if partition_ids is not None:
        cols["partitionId"] = pa.array(partition_ids, pa.int64())
    cols["embedding"] = pa.FixedSizeListArray.from_arrays(
        pa.array(vecs.ravel(), pa.float32()), vecs.shape[1])
    pq.write_table(pa.table(cols), path)


def load_embeddings(path):
    t = pq.read_table(path)
    dim = t.schema.field("embedding").type.list_size
    vecs = t["embedding"].combine_chunks().flatten().to_numpy().reshape(-1, dim)
    pids = t["partitionId"].to_numpy() if "partitionId" in t.column_names else None
    return t["nodeId"].to_numpy(), vecs, pids


def whole_graph_embeddings(dataset, cfg, out_root):
    path = f"{out_root}/whole/embeddings.parquet"
    if os.path.exists(path) and not cfg.retrain:
        print(f"[whole] reusing {path}")
        ids, vecs, _ = load_embeddings(path)
        return ids, vecs, None
    t0 = time.time()
    node_ids, src, dst = load_whole_graph(dataset)
    order, indptr, indices = build_csr(node_ids, src, dst)
    print(f"[whole] {len(order)} nodes, {len(indices) // 2} edges, "
          f"{int((np.diff(indptr.astype(np.int64)) == 0).sum())} isolated")
    ids, vecs = train_embeddings(order, indptr, indices, cfg, cfg.seed)
    save_embeddings(path, ids, vecs)
    train_s = time.time() - t0
    print(f"[whole] {len(ids)} embeddings in {train_s:.1f}s")
    return ids, vecs, train_s


def partitioned_graph_embeddings(dataset, source, k, cfg, out_root, tmp_dir):
    path = f"{out_root}/{source}/k{k}/embeddings.parquet"
    if os.path.exists(path) and not cfg.retrain:
        print(f"[{source} k={k}] reusing {path}")
        return load_embeddings(path) + (None,)
    graph = load_partitioned_graph(dataset, source, k, tmp_dir)
    if graph is None:
        return None
    node_ids, node_part, src, dst, edge_part = graph
    t0 = time.time()
    all_ids, all_vecs, all_pids = [], [], []
    for pid in np.unique(node_part):
        e = edge_part == pid
        order, indptr, indices = build_csr(node_ids[node_part == pid], src[e], dst[e])
        ids, vecs = train_embeddings(order, indptr, indices, cfg, cfg.seed + int(pid) + 1)
        print(f"[{source} k={k} piece={pid}] {len(order)} nodes, {len(indices) // 2} edges, "
              f"{len(ids)} embeddings")
        all_ids.append(ids)
        all_vecs.append(vecs)
        all_pids.append(np.full(len(ids), pid, dtype=np.int64))
    ids = np.concatenate(all_ids)
    vecs = np.concatenate(all_vecs)
    pids = np.concatenate(all_pids)
    save_embeddings(path, ids, vecs, pids)
    train_s = time.time() - t0
    print(f"[{source} k={k}] {len(ids)} embeddings in {train_s:.1f}s")
    return ids, vecs, pids, train_s



def kmeans_labels(vecs, k, seed):
    km = MiniBatchKMeans(n_clusters=k, n_init=3, batch_size=4096, random_state=seed)
    return km.fit_predict(vecs)


def silhouettes(vecs, labels, samples):
    return np.array([silhouette_score(vecs[s], labels[s]) for s in samples])


def evaluate(whole, whole_labels, part, k, cfg):
    w_ids, w_vecs = whole
    p_ids, p_vecs = part
    common, w_idx, p_idx = np.intersect1d(w_ids, p_ids, return_indices=True)
    w_lab = whole_labels[w_idx]
    p_lab = kmeans_labels(p_vecs, k, cfg.seed)[p_idx]
    rng = np.random.default_rng(cfg.seed + k)
    size = min(cfg.sil_sample, len(common))
    samples = [rng.choice(len(common), size, replace=False) for _ in range(cfg.sil_repeats)]
    sil_w = silhouettes(w_vecs[w_idx], w_lab, samples)
    sil_p = silhouettes(p_vecs[p_idx], p_lab, samples)
    return {
        "nodes_whole_embedded": len(w_ids),
        "nodes_lost_in_pieces": int(len(np.setdiff1d(w_ids, p_ids))),
        "nodes_evaluated": len(common),
        "silhouette_whole_mean": sil_w.mean(), "silhouette_whole_std": sil_w.std(),
        "silhouette_partitioned_mean": sil_p.mean(), "silhouette_partitioned_std": sil_p.std(),
        "silhouette_diff": sil_p.mean() - sil_w.mean(),
    }



SERIES_COLORS = {"whole": "#2a78d6", "cappg": "#eb6834", "kahip": "#1baf7a", "metis": "#eda100"}
SERIES_NAMES = {"whole": "Whole graph", "cappg": "capPG", "kahip": "KaHIP", "metis": "METIS"}


def plot(df, dataset, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(8, 5))
    ok = df[df["status"] == "OK"]
    missing = sorted(set(df.loc[df["status"] != "OK", "source"]) - set(ok["source"]))

    whole = ok.groupby("k", as_index=False)["silhouette_whole_mean"].first()
    lines = [("whole", whole["k"], whole["silhouette_whole_mean"], None)]
    for source in SOURCES:
        s = ok[ok["source"] == source].sort_values("k")
        if len(s):
            lines.append((source, s["k"], s["silhouette_partitioned_mean"],
                          s["silhouette_partitioned_std"]))
    for key, xs, ys, err in lines:
        ax.plot(xs, ys, color=SERIES_COLORS[key], linewidth=2, marker="o", markersize=7,
                label=SERIES_NAMES[key] if key == "whole" else f"{SERIES_NAMES[key]} pieces")
        if err is not None:
            ax.fill_between(xs, ys - err, ys + err, color=SERIES_COLORS[key], alpha=0.15, linewidth=0)
        ax.annotate(SERIES_NAMES[key], (xs.iloc[-1], ys.iloc[-1]), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=9, color="#52514e")

    for source in missing:
        ax.plot([], [], color=SERIES_COLORS[source], linestyle="none", marker="x",
                label=f"{SERIES_NAMES[source]}: MISSING (no partition files)")

    ax.set_xticks(sorted(df["k"].unique()))
    ax.set_xlabel("k (partitions = K-means clusters)")
    ax.set_ylabel("Silhouette score of K-means clusters")
    ax.set_title(f"{dataset}: K-means silhouette, whole-graph vs partitioned-graph embeddings")
    ax.grid(axis="y", color="#e6e5e0", linewidth=0.8)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)



def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, help="LDBC, CORDIS or GDELT")
    ap.add_argument("--k", default="2,4,6,8,10", help="comma-separated k values")
    ap.add_argument("--sources", default="cappg,kahip,metis",
                    help=f"comma-separated subset of {','.join(SOURCES)}")
    ap.add_argument("--dimensions", type=int, default=128)
    ap.add_argument("--walk-length", type=int, default=80)
    ap.add_argument("--num-walks", type=int, default=10)
    ap.add_argument("--mode", choices=["sparseotf", "precomp"], default="sparseotf",
                    help="precomp = original Node2Vec (precomputed alias tables); "
                         "sparseotf = same walks, probabilities computed on the fly")
    ap.add_argument("--max-alias-gb", type=float, default=150.0,
                    help="precomp only: abort before allocating alias tables larger than this")
    ap.add_argument("--p", type=float, default=1.0, help="Node2Vec return parameter")
    ap.add_argument("--q", type=float, default=1.0, help="Node2Vec in-out parameter")
    ap.add_argument("--window", type=int, default=10)
    ap.add_argument("--epochs", type=int, default=1)
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 2))
    ap.add_argument("--sil-sample", type=int, default=20000)
    ap.add_argument("--sil-repeats", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--retrain", action="store_true", help="ignore cached embeddings")
    cfg = ap.parse_args()
    if cfg.p <= 0 or cfg.q <= 0:
        ap.error("--p and --q must be > 0")

    k_values = [int(x) for x in cfg.k.split(",")]
    sources = [s.strip().lower() for s in cfg.sources.split(",")]
    bad = [s for s in sources if s not in SOURCES]
    if bad:
        ap.error(f"unknown source(s) {bad}, expected {SOURCES}")

    out_root = output_root(cfg.dataset, cfg.mode, cfg.p, cfg.q)
    os.makedirs(out_root, exist_ok=True)
    t_start = time.time()

    whole_ids, whole_vecs, whole_train_s = whole_graph_embeddings(cfg.dataset, cfg, out_root)

    whole_kmeans = {}

    rows = []
    for source in sources:
        for k in k_values:
            row = {"dataset": cfg.dataset, "source": source, "k": k, "n_clusters": k,
                   "mode": cfg.mode, "p": cfg.p, "q": cfg.q,
                   "whole_train_s": whole_train_s}
            tmp_dir = tempfile.mkdtemp(prefix="_tmp_", dir=out_root)
            try:
                part = partitioned_graph_embeddings(cfg.dataset, source, k, cfg, out_root, tmp_dir)
            finally:
                shutil.rmtree(tmp_dir, ignore_errors=True)
            if part is None:
                print(f"[{source} k={k}] partition files not found -> MISSING")
                rows.append({**row, "status": "MISSING"})
                continue
            p_ids, p_vecs, _, part_train_s = part
            t0 = time.time()
            if k not in whole_kmeans:
                whole_kmeans[k] = kmeans_labels(whole_vecs, k, cfg.seed)
            scores = evaluate((whole_ids, whole_vecs), whole_kmeans[k], (p_ids, p_vecs), k, cfg)
            rows.append({**row, "status": "OK", "partitioned_train_s": part_train_s,
                         "eval_s": time.time() - t0, **scores})
            print(f"[{source} k={k}] silhouette whole={scores['silhouette_whole_mean']:.4f} "
                  f"partitioned={scores['silhouette_partitioned_mean']:.4f} "
                  f"diff={scores['silhouette_diff']:+.4f}")

    df = pd.DataFrame(rows)
    csv_path = f"{out_root}/clustering_comparison.csv"
    df.to_csv(csv_path, index=False)
    print(f"\nwrote {csv_path}")
    if (df["status"] == "OK").any():
        png_path = f"{out_root}/silhouette_whole_vs_partitioned.png"
        plot(df, cfg.dataset, png_path)
        print(f"wrote {png_path}")
    print(f"total {time.time() - t_start:.1f}s")


if __name__ == "__main__":
    main()
