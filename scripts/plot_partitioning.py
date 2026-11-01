
import argparse
import os
import glob
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import seaborn as sns
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.patches import Patch
from matplotlib.lines import Line2D


TEAL   = "#1D9E75"
CORAL  = "#D85A30"
AMBER  = "#BA7517"
BLUE   = "#378ADD"
GRAY   = "#888780"
DARK   = "#2C2C2A"
GREEN  = "#2ecc71"
RED    = "#e74c3c"
PURPLE = "#9b59b6"
ORANGE = "#e67e22"

PALETTE = [BLUE, CORAL, TEAL, AMBER, PURPLE, ORANGE, GREEN, RED]

sns.set_theme(style="whitegrid", font_scale=1.0)
plt.rcParams.update({
    "font.family":       "DejaVu Sans",
    "axes.spines.top":   False,
    "axes.spines.right": False,
    "axes.grid":         True,
    "grid.color":        "#E8E6DF",
    "grid.linewidth":    0.5,
    "figure.facecolor":  "white",
    "axes.facecolor":    "white",
    "text.color":        DARK,
    "axes.labelcolor":   DARK,
    "xtick.color":       GRAY,
    "ytick.color":       GRAY,
})

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_DIR = os.path.join(PROJECT_ROOT, "output/partitioner-viz/stats")
OUT_DIR = os.path.join(PROJECT_ROOT, "output/partitioner-viz/plots")
CONF_FILE = os.path.join(PROJECT_ROOT, "conf/application.conf")



def fmt_number(n):
    if n >= 1_000_000:
        return f"{n/1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n/1_000:.0f}K"
    return str(int(n))


def resolve_dataset_name(conf_file=CONF_FILE):
    try:
        with open(conf_file) as f:
            for line in f:
                line = line.strip()
                if line.startswith("activeDataset") and "Lower" not in line and "=" in line:
                    return line.split("=", 1)[1].strip().strip('"')
    except OSError:
        pass
    return None


def sort_bars_desc(labels, values, *parallel):
    order = sorted(range(len(values)), key=lambda i: values[i], reverse=True)
    sorted_labels = [labels[i] for i in order]
    sorted_values = [values[i] for i in order]
    sorted_parallel = [[p[i] for i in order] for p in parallel]
    return (sorted_labels, sorted_values, *sorted_parallel)


def annotate_dataset(ax, dataset, y=1.1):
    if dataset:
        ax.text(0.5, y, f"Dataset: {dataset}", transform=ax.transAxes,
                ha="center", va="bottom", fontsize=9.5, color=GRAY)


def load(csv_dir, filename):
    path = os.path.join(csv_dir, filename)
    if not os.path.exists(path):
        print(f"  [WARN] {filename} not found in {csv_dir} — skipping")
        return None
    return pd.read_csv(path)


def load_summary(csv_dir, k):
    return load(csv_dir, f"kahip_summary_k{k}.csv")

def load_seeds(csv_dir, k):
    return load(csv_dir, f"kahip_seeds_k{k}.csv")

def load_parts(csv_dir, k):
    return load(csv_dir, f"kahip_partition_sizes_k{k}.csv")

def load_metrics(csv_dir, k):
    return load(csv_dir, f"partition_metrics_k{k}.csv")

def get_summary_value(csv_dir, k, metric):
    df = load_summary(csv_dir, k)
    if df is None:
        return None
    row = df[df["metric"] == metric]
    if row.empty:
        return None
    try:
        return float(row["value"].iloc[0])
    except (ValueError, TypeError):
        return None


def detect_k_in_dir(csv_dir):
    files = glob.glob(os.path.join(csv_dir, "kahip_summary_k*.csv"))
    ks = []
    for f in files:
        try:
            ks.append(int(os.path.basename(f).split("kahip_summary_k")[1].replace(".csv", "")))
        except ValueError:
            pass
    return sorted(ks)


def detect_k_subdirs(base_dir):
    result = {}
    if not os.path.isdir(base_dir):
        return result
    for entry in os.scandir(base_dir):
        if entry.is_dir() and entry.name.startswith("k"):
            try:
                k = int(entry.name[1:])
                if os.path.exists(os.path.join(entry.path, f"kahip_summary_k{k}.csv")):
                    result[k] = entry.path
            except ValueError:
                pass
    return dict(sorted(result.items()))



def plot_seed_cut(df_seeds, k, ax, dataset=None):
    seeds  = df_seeds["seed"].astype(str).tolist()
    cuts   = df_seeds["cut"].tolist()
    colors = [GREEN if b else BLUE for b in df_seeds["is_best"]]
    seeds, cuts, colors = sort_bars_desc(seeds, cuts, colors)

    bars = ax.bar(seeds, cuts, color=colors, width=0.6, edgecolor="white", linewidth=0.8)
    y_off = max(cuts) * 0.01
    for bar, val in zip(bars, cuts):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + y_off,
                fmt_number(val), ha="center", fontsize=9, color=GRAY)
    ax.set_xlabel("Seed", fontsize=10)
    ax.set_ylabel("Edge Cut", fontsize=10)
    ax.set_title(f"Seed Comparison — Edge Cut  (k={k})", fontsize=13, color=DARK)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: fmt_number(x)))
    ax.legend(handles=[Patch(color=GREEN, label="Best seed"),
                        Patch(color=BLUE,  label="Other seeds")], fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_seed_balance(df_seeds, k, ax, dataset=None):
    seeds = df_seeds["seed"].astype(str).tolist()
    ratio = df_seeds["balance_ratio"].tolist()
    colors = [GREEN if b else ORANGE for b in df_seeds["is_best"]]
    seeds, ratio, colors = sort_bars_desc(seeds, ratio, colors)

    bars = ax.bar(seeds, ratio, color=colors, width=0.6, edgecolor="white", linewidth=0.8)
    ax.axhline(y=1.0,  color=GREEN, linestyle="--", linewidth=1.5, label="Ideal (1.0)")
    ax.axhline(y=1.05, color=RED,   linestyle="--", linewidth=1.2, label="+5% limit (1.05)")
    for bar, val in zip(bars, ratio):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.002,
                f"{val:.4f}", ha="center", fontsize=9, color=GRAY)
    ax.set_xlabel("Seed", fontsize=10)
    ax.set_ylabel("Balance Ratio", fontsize=10)
    ax.set_title(f"Seed Comparison — Balance Ratio  (k={k})", fontsize=13, color=DARK)
    ax.legend(fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_seed_timing(df_seeds, k, ax, dataset=None):
    seeds   = df_seeds["seed"].astype(str).tolist()
    elapsed = df_seeds["elapsed_ms"].tolist()
    colors = [GREEN if b else PURPLE for b in df_seeds["is_best"]]
    seeds, elapsed, colors = sort_bars_desc(seeds, elapsed, colors)

    bars = ax.bar(seeds, elapsed, color=colors, width=0.6, edgecolor="white", linewidth=0.8)
    y_off = max(elapsed) * 0.01
    for bar, val in zip(bars, elapsed):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + y_off,
                f"{int(val)}ms", ha="center", fontsize=9, color=GRAY)
    ax.set_xlabel("Seed", fontsize=10)
    ax.set_ylabel("Elapsed (ms)", fontsize=10)
    ax.set_title(f"Seed Timing  (k={k})", fontsize=13, color=DARK)
    ax.legend(handles=[Patch(color=GREEN,  label="Best seed"),
                        Patch(color=PURPLE, label="Other seeds")], fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_partition_balance(df_parts, k, ax, dataset=None):
    part_labels = [f"Partition {p}" for p in df_parts["partition"]]
    weights     = df_parts["node_weight"].tolist()
    ideal       = df_parts["ideal_weight"].iloc[0]
    max_allowed = ideal * 1.05
    part_labels, weights = sort_bars_desc(part_labels, weights)

    bars = ax.bar(part_labels, weights, color=BLUE, width=0.5,
                  edgecolor="white", linewidth=0.8)
    ax.axhline(y=ideal,       color=GREEN, linestyle="--", linewidth=1.5,
               label=f"Ideal ({fmt_number(int(ideal))})")
    ax.axhline(y=max_allowed, color=RED,   linestyle="--", linewidth=1.2,
               label=f"Max +5% ({fmt_number(int(max_allowed))})")
    y_off = max(weights) * 0.005
    for bar, val in zip(bars, weights):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + y_off,
                fmt_number(val), ha="center", fontsize=9, color=GRAY)
    ax.set_ylabel("Node Weight", fontsize=10)
    ax.set_title(f"Partition Balance — Node Weights  (k={k})", fontsize=13, color=DARK)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: fmt_number(x)))
    ax.legend(fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_imbalance_pct(df_parts, k, ax, dataset=None):
    part_labels = [f"Partition {p}" for p in df_parts["partition"]]
    imb_vals    = df_parts["imbalance_pct"].tolist()
    part_labels, imb_vals = sort_bars_desc(part_labels, imb_vals)
    bar_colors  = [GREEN if abs(v) <= 5.0 else RED for v in imb_vals]

    bars = ax.bar(part_labels, imb_vals, color=bar_colors, width=0.5,
                  edgecolor="white", linewidth=0.8)
    ax.axhline(y= 5.0, color=RED,  linestyle="--", linewidth=1.2)
    ax.axhline(y=-5.0, color=RED,  linestyle="--", linewidth=1.2)
    ax.axhline(y= 0.0, color=GRAY, linestyle="-",  linewidth=0.8, alpha=0.5)
    for bar, val in zip(bars, imb_vals):
        ypos = bar.get_height() + 0.1 if val >= 0 else bar.get_height() - 1.2
        ax.text(bar.get_x() + bar.get_width()/2, ypos, f"{val:.1f}%",
                ha="center", fontsize=9, color=GRAY)
    ax.set_ylabel("Imbalance %", fontsize=10)
    ax.set_title(f"Imbalance % per Partition  (k={k})", fontsize=13, color=DARK)
    ax.legend(handles=[Patch(color=GREEN, label="Within 5%"),
                        Patch(color=RED,   label="Exceeds 5%")], fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_supernode_count(df_parts, k, ax, dataset=None):
    part_labels = [f"Partition {p}" for p in df_parts["partition"]]
    counts      = df_parts["supernode_count"].tolist()
    part_labels, counts = sort_bars_desc(part_labels, counts)
    colors = [PALETTE[i % len(PALETTE)] for i in range(len(part_labels))]

    bars = ax.bar(part_labels, counts, color=colors, width=0.5,
                  edgecolor="white", linewidth=0.8)
    y_off = max(counts) * 0.01
    for bar, val in zip(bars, counts):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + y_off,
                str(int(val)), ha="center", fontsize=10, color=GRAY)
    ax.set_ylabel("Supernode Count", fontsize=10)
    ax.set_title(f"Supernode Count per Partition  (k={k})", fontsize=13, color=DARK)
    annotate_dataset(ax, dataset)



def plot_cut_vs_k(all_summaries, k_values, ax):
    cut_by_k = [float(all_summaries[k]["best_cut"]) for k in k_values]
    x = np.arange(len(k_values))
    ax.plot(x, cut_by_k, color=BLUE, marker="o", linewidth=2, markersize=8,
            markerfacecolor=GREEN, markeredgecolor=BLUE)
    ax.fill_between(x, cut_by_k, alpha=0.12, color=BLUE)
    for i, v in enumerate(cut_by_k):
        ax.text(i, v * 1.01, fmt_number(v), ha="center", va="bottom", fontsize=9, color=GRAY)
    ax.set_xlabel("k (number of partitions)", fontsize=10)
    ax.set_ylabel("Best Edge Cut", fontsize=10)
    ax.set_title("Best Edge Cut vs k", fontsize=13, color=DARK)
    ax.set_xticks(x); ax.set_xticklabels([str(k) for k in k_values])
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda y, _: fmt_number(y)))


def plot_balance_vs_k(all_summaries, k_values, ax):
    bal_by_k = [float(all_summaries[k]["best_balance_ratio"]) for k in k_values]
    x = np.arange(len(k_values))
    ax.plot(x, bal_by_k, color=ORANGE, marker="o", linewidth=2, markersize=8,
            markerfacecolor=GREEN, markeredgecolor=ORANGE)
    ax.axhline(y=1.0,  color=GREEN, linestyle="--", linewidth=1.5, label="Ideal (1.0)")
    ax.axhline(y=1.05, color=RED,   linestyle="--", linewidth=1.2, label="+5% limit")
    ax.fill_between(x, bal_by_k, alpha=0.12, color=ORANGE)
    for i, v in enumerate(bal_by_k):
        ax.text(i, v * 1.005, f"{v:.4f}", ha="center", va="bottom", fontsize=9, color=GRAY)
    ax.set_xlabel("k (number of partitions)", fontsize=10)
    ax.set_ylabel("Balance Ratio", fontsize=10)
    ax.set_title("Best Balance Ratio vs k", fontsize=13, color=DARK)
    ax.set_xticks(x); ax.set_xticklabels([str(k) for k in k_values])
    ax.legend(fontsize=9, frameon=False)


def plot_runtime_vs_k(all_summaries, k_values, ax):
    time_by_k = [float(all_summaries[k]["total_time_s"]) for k in k_values]
    x = np.arange(len(k_values))
    ax.plot(x, time_by_k, color=PURPLE, marker="s", linewidth=2, markersize=8,
            markerfacecolor=ORANGE, markeredgecolor=PURPLE)
    ax.fill_between(x, time_by_k, alpha=0.12, color=PURPLE)
    for i, v in enumerate(time_by_k):
        ax.text(i, v * 1.01, f"{v:.2f}s", ha="center", va="bottom", fontsize=9, color=GRAY)
    ax.set_xlabel("k (number of partitions)", fontsize=10)
    ax.set_ylabel("Total Time (s)", fontsize=10)
    ax.set_title("KaHIP Total Runtime vs k", fontsize=13, color=DARK)
    ax.set_xticks(x); ax.set_xticklabels([str(k) for k in k_values])


def plot_partition_sizes_per_k(all_parts, k_values, ax, dataset=None):
    max_k = max(k_values)

    totals = {k: sum(float(all_parts[k][all_parts[k]["partition"] == p_idx]["node_weight"].values[0])
                      if len(all_parts[k][all_parts[k]["partition"] == p_idx]) > 0 else 0.0
                      for p_idx in range(max_k))
              for k in k_values}
    sorted_k = sorted(k_values, key=lambda k: totals[k], reverse=True)

    x       = np.arange(len(sorted_k))
    bottoms = np.zeros(len(sorted_k))
    for p_idx in range(max_k):
        vals = []
        for k in sorted_k:
            df  = all_parts[k]
            row = df[df["partition"] == p_idx]
            vals.append(float(row["node_weight"].values[0]) if len(row) > 0 else 0.0)
        ax.bar(x, vals, 0.55, bottom=bottoms, color=PALETTE[p_idx % len(PALETTE)],
               edgecolor="white", linewidth=0.5, label=f"Partition {p_idx}")
        bottoms += np.array(vals)
    ax.set_xlabel("k (number of partitions)", fontsize=10)
    ax.set_ylabel("Total Node Weight", fontsize=10)
    ax.set_title("Partition Size Distribution per k", fontsize=13, color=DARK)
    ax.set_xticks(x); ax.set_xticklabels([f"k={k}" for k in sorted_k])
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda y, _: fmt_number(y)))
    ax.legend(loc="upper right", fontsize=9, frameon=False)
    annotate_dataset(ax, dataset)


def plot_overall_k_summary(all_summaries, k_values, ax1, ax2, ax3, ax4):
    cut_by_k       = [float(all_summaries[k]["best_cut"])           for k in k_values]
    bal_by_k       = [float(all_summaries[k]["best_balance_ratio"]) for k in k_values]
    time_by_k      = [float(all_summaries[k]["total_time_s"])       for k in k_values]
    best_seed_by_k = [int(float(all_summaries[k]["best_seed"]))     for k in k_values]
    x        = np.arange(len(k_values))
    k_labels = [str(k) for k in k_values]

    ax1.plot(x, cut_by_k, marker="o", linewidth=2, color=BLUE)
    ax1.fill_between(x, cut_by_k, alpha=0.12, color=BLUE)
    for i, v in enumerate(cut_by_k):
        ax1.text(i, v * 1.01, fmt_number(v), ha="center", va="bottom", fontsize=9, color=GRAY)
    ax1.set_title("Best Edge Cut vs k", fontsize=12, color=DARK)
    ax1.set_xlabel("k"); ax1.set_ylabel("Best Edge Cut")
    ax1.set_xticks(x); ax1.set_xticklabels(k_labels)
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda y, _: fmt_number(y)))

    ax2.plot(x, bal_by_k, marker="o", linewidth=2, color=ORANGE)
    ax2.axhline(y=1.0,  color=GREEN, linestyle="--", linewidth=1.2, label="Ideal (1.0)")
    ax2.axhline(y=1.05, color=RED,   linestyle="--", linewidth=1.0, label="+5%")
    for i, v in enumerate(bal_by_k):
        ax2.text(i, v * 1.003, f"{v:.4f}", ha="center", va="bottom", fontsize=9, color=GRAY)
    ax2.set_title("Best Balance Ratio vs k", fontsize=12, color=DARK)
    ax2.set_xlabel("k"); ax2.set_ylabel("Balance Ratio")
    ax2.set_xticks(x); ax2.set_xticklabels(k_labels)
    ax2.legend(fontsize=8, frameon=False)

    ax3.plot(x, time_by_k, marker="s", linewidth=2, color=PURPLE)
    ax3.fill_between(x, time_by_k, alpha=0.12, color=PURPLE)
    for i, v in enumerate(time_by_k):
        ax3.text(i, v * 1.01, f"{v:.2f}s", ha="center", va="bottom", fontsize=9, color=GRAY)
    ax3.set_title("Total Runtime vs k", fontsize=12, color=DARK)
    ax3.set_xlabel("k"); ax3.set_ylabel("Time (s)")
    ax3.set_xticks(x); ax3.set_xticklabels(k_labels)

    seed_labels, seed_vals = sort_bars_desc(k_labels, best_seed_by_k)
    bars = ax4.bar(seed_labels, seed_vals, color=TEAL, width=0.55,
                   edgecolor="white", linewidth=0.8)
    for bar, v in zip(bars, seed_vals):
        ax4.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.2, str(v),
                 ha="center", va="bottom", fontsize=9, color=GRAY)
    ax4.set_title("Best Seed per k", fontsize=12, color=DARK)
    ax4.set_xlabel("k"); ax4.set_ylabel("Seed")



def plot_combined_partition_overview(all_parts, k_values, out_dir, pdf, dataset=None):
    max_partitions = max(k_values)
    n_k            = len(k_values)
    bar_width      = 0.7 / max_partitions

    fig, ax = plt.subplots(figsize=(16, 7))
    group_centers = np.arange(n_k)

    partition_colors = {p_idx: PALETTE[p_idx % len(PALETTE)] for p_idx in range(max_partitions)}

    for gi, k in enumerate(k_values):
        df = all_parts[k]
        group_bars = []
        for p_idx in range(max_partitions):
            row = df[df["partition"] == p_idx]
            height = float(row["node_weight"].values[0]) if len(row) > 0 else 0.0
            group_bars.append((p_idx, height))

        group_bars.sort(key=lambda t: t[1], reverse=True)

        for j, (p_idx, height) in enumerate(group_bars):
            offset = (j - (max_partitions - 1) / 2.0) * bar_width
            bar = ax.bar(
                group_centers[gi] + offset,
                height,
                width    = bar_width * 0.88,
                color    = partition_colors[p_idx],
                edgecolor= "white",
                linewidth= 0.6,
            )[0]

            if height > 0:
                ax.text(
                    bar.get_x() + bar.get_width() / 2,
                    bar.get_height() * 1.01,
                    fmt_number(height),
                    ha="center", va="bottom",
                    fontsize=7, color=GRAY, rotation=45
                )

    for i, k in enumerate(k_values):
        ideal = float(all_parts[k]["ideal_weight"].iloc[0])
        ax.hlines(
            ideal,
            group_centers[i] - 0.38,
            group_centers[i] + 0.38,
            colors     = GREEN,
            linewidths = 1.8,
            linestyles = "--",
            zorder     = 5
        )

    ideal_handle = Line2D([0], [0], color=GREEN, linewidth=1.8,
                          linestyle="--", label="Ideal weight per k")
    partition_handles = [Patch(color=partition_colors[p_idx], label=f"Partition {p_idx}")
                          for p_idx in range(max_partitions)]

    ax.set_xticks(group_centers)
    ax.set_xticklabels([f"k = {k}" for k in k_values], fontsize=12)
    ax.set_xlabel("Number of Partitions  (k)", fontsize=12)
    ax.set_ylabel("Node Weight", fontsize=12)
    dataset_prefix = f"{dataset} Graph  —  " if dataset else ""
    ax.set_title(
        f"{dataset_prefix}Partition Node Weight Distribution Across All k Values",
        fontsize=14, fontweight="bold", color=DARK, pad=16
    )
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda y, _: fmt_number(y)))

    ax.legend(
        partition_handles + [ideal_handle],
        [h.get_label() for h in partition_handles] + ["Ideal weight per k"],
        loc="upper right", fontsize=9, frameon=True, framealpha=0.85
    )

    plt.tight_layout()

    png_path = os.path.join(out_dir, "10_combined_partition_overview_all_k.png")
    fig.savefig(png_path, dpi=150, bbox_inches="tight")
    print(f"  Saved 10_combined_partition_overview_all_k.png  ->  {png_path}")

    pdf.savefig(fig, bbox_inches="tight")
    plt.close(fig)



def plot_partition_metrics_figure(df_metrics, structural_cut, k, out_dir, pdf, dataset=None):
    parts = df_metrics.copy()
    parts = parts[pd.to_numeric(parts["partition"], errors="coerce").notna()].copy()
    parts["partition"]        = parts["partition"].astype(int)
    parts["balance_ratio"]    = pd.to_numeric(parts["balance_ratio"],    errors="coerce")
    parts["locality_pct"]     = pd.to_numeric(parts["locality_pct"],     errors="coerce")
    parts["inter_edge_weight"]= pd.to_numeric(parts["inter_edge_weight"],errors="coerce")
    parts = parts.sort_values("partition")

    if parts.empty:
        return

    labels = [f"P{p}" for p in parts["partition"]]

    fig, axes = plt.subplots(1, 3, figsize=(18, 6))
    title = f"Partition Quality Metrics  (k={k})   |   Structural Cut = {fmt_number(int(structural_cut))}"
    if dataset:
        title = f"{dataset} — {title}"
    fig.suptitle(title, fontsize=14, fontweight="bold", color=DARK, y=1.03)

    ax = axes[0]
    bal_labels, bal = sort_bars_desc(labels, parts["balance_ratio"].tolist())
    bar_colors = [GREEN if abs(b - 1.0) <= 0.05 else AMBER if abs(b - 1.0) <= 0.15 else CORAL
                  for b in bal]
    bars = ax.bar(bal_labels, bal, color=bar_colors, width=0.6, edgecolor="white", linewidth=0.8)
    ax.axhline(1.0,  color=GREEN, linestyle="--", linewidth=1.5, label="Ideal (1.0)")
    ax.axhline(1.05, color=RED,   linestyle="--", linewidth=1.2, label="+5% limit")
    for bar, v in zip(bars, bal):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.003,
                f"{v:.3f}", ha="center", fontsize=9, color=GRAY)
    ax.set_title("Balance Ratio per Partition", fontsize=12)
    ax.set_ylabel("Partition Weight / Ideal Weight")
    ax.legend(fontsize=8, frameon=False)

    ax = axes[1]
    loc_labels, loc = sort_bars_desc(labels, parts["locality_pct"].tolist())
    loc_colors = [GREEN if l >= 80 else AMBER if l >= 60 else CORAL for l in loc]
    bars = ax.bar(loc_labels, loc, color=loc_colors, width=0.6, edgecolor="white", linewidth=0.8)
    ax.set_ylim(0, 115)
    for bar, v in zip(bars, loc):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1,
                f"{v:.1f}%", ha="center", fontsize=9, color=GRAY)
    ax.set_title("Edge Locality per Partition\n(% of edge weight staying inside)", fontsize=12)
    ax.set_ylabel("Intra-Partition Edge Weight %")
    ax.legend(handles=[
        Patch(color=GREEN, label=u"≥ 80% (good)"),
        Patch(color=AMBER, label="60–80%"),
        Patch(color=CORAL, label="< 60% (poor)")
    ], fontsize=8, frameon=False)

    ax = axes[2]
    inter_labels, inter = sort_bars_desc(labels, parts["inter_edge_weight"].tolist())
    bars = ax.bar(inter_labels, inter, color=CORAL, width=0.6, edgecolor="white", linewidth=0.8)
    for bar, v in zip(bars, inter):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() * 1.02,
                fmt_number(v), ha="center", fontsize=9, color=GRAY)
    ax.set_title("Cut-Edge Exposure per Partition\n(lower = better isolated)", fontsize=12)
    ax.set_ylabel("Inter-Partition Edge Weight")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: fmt_number(x)))

    plt.tight_layout()
    pdf.savefig(fig, bbox_inches="tight")
    fname = f"05_partition_metrics_k{k}.png"
    fig.savefig(os.path.join(out_dir, fname), dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved {fname}")


def _write_per_k_pages(pdf, out_dir, csv_dir, k, df_seeds, df_parts, dataset=None):
    suffix = f"   |   Dataset: {dataset}" if dataset else ""
    if df_seeds is not None:
        fig, axes = plt.subplots(1, 2, figsize=(14, 6))
        fig.suptitle(f"KaHIP Seed Comparison  (k={k}){suffix}", fontsize=15,
                     fontweight="bold", color=DARK, y=1.02)
        plot_seed_cut(df_seeds, k, axes[0])
        plot_seed_balance(df_seeds, k, axes[1])
        plt.tight_layout()
        pdf.savefig(fig, bbox_inches="tight")
        fig.savefig(os.path.join(out_dir, f"01_seed_comparison_k{k}.png"),
                    dpi=150, bbox_inches="tight")
        plt.close(fig)
        print(f"  Saved 01_seed_comparison_k{k}.png")

        fig, ax = plt.subplots(figsize=(10, 5))
        plot_seed_timing(df_seeds, k, ax)
        plt.tight_layout()
        pdf.savefig(fig, bbox_inches="tight")
        fig.savefig(os.path.join(out_dir, f"02_seed_timing_k{k}.png"),
                    dpi=150, bbox_inches="tight")
        plt.close(fig)
        print(f"  Saved 02_seed_timing_k{k}.png")

    if df_parts is not None:
        fig, axes = plt.subplots(1, 2, figsize=(14, 6))
        fig.suptitle(f"Partition Balance  (k={k}){suffix}", fontsize=15,
                     fontweight="bold", color=DARK, y=1.02)
        plot_partition_balance(df_parts, k, axes[0])
        plot_imbalance_pct(df_parts, k, axes[1])
        plt.tight_layout()
        pdf.savefig(fig, bbox_inches="tight")
        fig.savefig(os.path.join(out_dir, f"03_partition_balance_k{k}.png"),
                    dpi=150, bbox_inches="tight")
        plt.close(fig)
        print(f"  Saved 03_partition_balance_k{k}.png")

        fig, ax = plt.subplots(figsize=(10, 5))
        plot_supernode_count(df_parts, k, ax, dataset=dataset)
        plt.tight_layout()
        pdf.savefig(fig, bbox_inches="tight")
        fig.savefig(os.path.join(out_dir, f"04_supernode_count_k{k}.png"),
                    dpi=150, bbox_inches="tight")
        plt.close(fig)
        print(f"  Saved 04_supernode_count_k{k}.png")

    df_metrics = load_metrics(csv_dir, k)
    if df_metrics is not None:
        structural_cut = get_summary_value(csv_dir, k, "structural_cut") or 0
        plot_partition_metrics_figure(df_metrics, int(structural_cut), k, out_dir, pdf, dataset=dataset)



def main(csv_dir: str = CSV_DIR, out_dir: str = OUT_DIR, dataset: str = None):
    os.makedirs(out_dir, exist_ok=True)
    dataset = dataset or resolve_dataset_name()

    subdir_map = detect_k_subdirs(csv_dir)
    flat_ks    = detect_k_in_dir(csv_dir)

    if subdir_map:
        print(f"[visualizer] COMBINED mode — k values found: {sorted(subdir_map)}")

        all_summaries = {}
        all_parts     = {}

        for k, kdir in subdir_map.items():
            s = load_summary(kdir, k)
            p = load_parts(kdir, k)
            if s is None or p is None:
                print(f"  [WARN] Incomplete CSVs for k={k} — skipping")
                continue
            all_summaries[k] = dict(zip(s["metric"], s["value"]))
            all_parts[k]     = p

        valid_k = sorted(all_summaries.keys())
        if not valid_k:
            print("[visualizer] No valid data found. Exiting.")
            return

        for k in valid_k:
            kdir     = subdir_map[k]
            k_outdir = os.path.join(out_dir, f"k{k}")
            os.makedirs(k_outdir, exist_ok=True)
            pdf_path = os.path.join(k_outdir, "partitioner_report.pdf")
            with PdfPages(pdf_path) as pdf:
                _write_per_k_pages(pdf, k_outdir, kdir, k,
                                   load_seeds(kdir, k), all_parts[k], dataset=dataset)
                d = pdf.infodict()
                d["Title"]   = f"KaHIP Partitioning Report k={k}"
                d["Subject"] = "Graph partitioning statistics"
            print(f"  [k={k}] Report -> {pdf_path}")

        if len(valid_k) < 2:
            print("[visualizer] Only one k value — skipping combined plots.")
            return

        combined_pdf_path = os.path.join(out_dir, "combined_all_k_report.pdf")
        with PdfPages(combined_pdf_path) as pdf:

            fig, axes = plt.subplots(2, 2, figsize=(14, 10))
            title = "KaHIP Overall Summary Across All k Values"
            if dataset:
                title += f"  —  Dataset: {dataset}"
            fig.suptitle(title, fontsize=15, fontweight="bold", color=DARK, y=1.02)
            plot_overall_k_summary(all_summaries, valid_k,
                                   axes[0,0], axes[0,1], axes[1,0], axes[1,1])
            plt.tight_layout()
            pdf.savefig(fig, bbox_inches="tight")
            fig.savefig(os.path.join(out_dir, "05_overall_summary_all_k.png"),
                        dpi=150, bbox_inches="tight")
            plt.close(fig)
            print("  Saved 05_overall_summary_all_k.png")

            fig, ax = plt.subplots(figsize=(10, 5))
            plot_cut_vs_k(all_summaries, valid_k, ax)
            plt.tight_layout()
            pdf.savefig(fig, bbox_inches="tight")
            fig.savefig(os.path.join(out_dir, "06_best_cut_vs_k.png"),
                        dpi=150, bbox_inches="tight")
            plt.close(fig)
            print("  Saved 06_best_cut_vs_k.png")

            fig, ax = plt.subplots(figsize=(10, 5))
            plot_balance_vs_k(all_summaries, valid_k, ax)
            plt.tight_layout()
            pdf.savefig(fig, bbox_inches="tight")
            fig.savefig(os.path.join(out_dir, "07_best_balance_vs_k.png"),
                        dpi=150, bbox_inches="tight")
            plt.close(fig)
            print("  Saved 07_best_balance_vs_k.png")

            fig, ax = plt.subplots(figsize=(12, 6))
            plot_partition_sizes_per_k(all_parts, valid_k, ax, dataset=dataset)
            plt.tight_layout()
            pdf.savefig(fig, bbox_inches="tight")
            fig.savefig(os.path.join(out_dir, "08_partition_sizes_per_k.png"),
                        dpi=150, bbox_inches="tight")
            plt.close(fig)
            print("  Saved 08_partition_sizes_per_k.png")

            fig, ax = plt.subplots(figsize=(10, 5))
            plot_runtime_vs_k(all_summaries, valid_k, ax)
            plt.tight_layout()
            pdf.savefig(fig, bbox_inches="tight")
            fig.savefig(os.path.join(out_dir, "09_runtime_vs_k.png"),
                        dpi=150, bbox_inches="tight")
            plt.close(fig)
            print("  Saved 09_runtime_vs_k.png")

            plot_combined_partition_overview(all_parts, valid_k, out_dir, pdf, dataset=dataset)

            d = pdf.infodict()
            d["Title"]   = "KaHIP Combined Report — All k Values"
            d["Subject"] = "Graph partitioning statistics"

        print(f"\n  Combined PDF  ->  {combined_pdf_path}")
        print(f"  All PNGs      ->  {out_dir}")
        return

    if flat_ks:
        print(f"[visualizer] PER-K mode — k values in dir: {flat_ks}")
        focus_k  = flat_ks[0]
        df_seeds = load_seeds(csv_dir, focus_k)
        df_parts = load_parts(csv_dir, focus_k)

        pdf_path = os.path.join(out_dir, "partitioner_report.pdf")
        with PdfPages(pdf_path) as pdf:
            _write_per_k_pages(pdf, out_dir, csv_dir, focus_k, df_seeds, df_parts, dataset=dataset)
            d = pdf.infodict()
            d["Title"]   = f"KaHIP Partitioning Report k={focus_k}"
            d["Subject"] = "Graph partitioning statistics"
        print(f"  Report -> {pdf_path}")
        return

    print("[visualizer] No CSV files or k-subdirs found. Nothing to do.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Visualize KaHIP partitioner CSV output")
    parser.add_argument("--csv_dir", default=CSV_DIR,
                        help="stats/ parent dir (with k4/,k6/,... subdirs)  OR  a single stats/kN/ dir")
    parser.add_argument("--out_dir",  default=OUT_DIR,
                        help="output directory for PNGs and PDF")
    parser.add_argument("--dataset", default=None,
                        help="Dataset name to label plots with (default: activeDataset from application.conf)")
    args = parser.parse_args()
    print(f"[visualizer] csv_dir = {args.csv_dir}")
    print(f"[visualizer] out_dir = {args.out_dir}")
    main(args.csv_dir, args.out_dir, args.dataset)
    print("[visualizer] Done.")
