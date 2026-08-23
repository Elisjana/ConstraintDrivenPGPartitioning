import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm

plt.rcParams["font.family"] = "cmr10"
plt.rcParams["axes.formatter.use_mathtext"] = True

DATASETS = ["LDBC", "CORDIS", "GDELT"]

def avg_partition_total(path, tail=5):
    df = pd.read_csv(path)
    tot = df[df["mode"] == "per_partition_total"]
    return tot["runtimeSeconds"].tail(tail).mean()

metis = {
    "LDBC": avg_partition_total("reasoning_results_baselines/METIS/LDBC/metis/metrics_summary.csv"),
    "CORDIS": avg_partition_total("reasoning_results_baselines/METIS/CORDIS/metis/metrics_summary.csv"),
    "GDELT": avg_partition_total("reasoning_results_baselines/METIS/GDELT/metis/metrics_summary.csv"),
}

kahip = {
    "LDBC": avg_partition_total("reasoning_results_baselines/KAHIP/LDBC/kahip/metrics_summary.csv"),
    "CORDIS": avg_partition_total("reasoning_results_baselines/KAHIP/CORDIS/kahip/metrics_summary.csv"),
    "GDELT": None,  # timed out, no result
}

cappg = {
    "LDBC": avg_partition_total("reasoning_results_final_plots/LDBC/metrics_summary.csv"),
    "CORDIS": avg_partition_total("reasoning_results_final_plots/CORDIS/metrics_summary.csv"),
    "GDELT": avg_partition_total("reasoning_results_final_plots/GDELT/metrics_summary.csv"),
}

print("METIS:", metis)
print("KaHIP:", kahip)
print("capPG:", cappg)

COLOR_METIS = "#FB8C00"
COLOR_KAHIP = "#43A047"
COLOR_CAPPG = "#1976D2"

fig, ax = plt.subplots(figsize=(14.79, 9.54), dpi=100)

bar_width = 0.27
group_gap = 1.0
x = [i * group_gap for i in range(len(DATASETS))]

ylim_top = 2500

for i, ds in enumerate(DATASETS):
    center = x[i]
    offsets = [-bar_width - 0.02, 0, bar_width + 0.02]

    # METIS (orange) - always first
    v = metis[ds]
    ax.bar(center + offsets[0], v, width=bar_width, color=COLOR_METIS, zorder=3)
    ax.text(center + offsets[0], v + ylim_top * 0.012, f"{v:.1f}",
            ha="center", va="bottom", fontsize=13, fontweight="bold")

    # KaHIP (green) - second; hatched placeholder if timed out
    v = kahip[ds]
    if v is None:
        placeholder = ylim_top * 0.972
        ax.bar(center + offsets[1], placeholder, width=bar_width,
               color=COLOR_KAHIP, alpha=0.35, hatch="//", edgecolor=COLOR_KAHIP,
               linewidth=1.2, zorder=3)
        ax.text(center + offsets[1], placeholder * 0.46, r"$\infty$",
                ha="center", va="center", fontsize=34, color=COLOR_KAHIP, fontweight="bold")
    else:
        ax.bar(center + offsets[1], v, width=bar_width, color=COLOR_KAHIP, zorder=3)
        ax.text(center + offsets[1], v + ylim_top * 0.012, f"{v:.1f}",
                ha="center", va="bottom", fontsize=13, fontweight="bold")

    # capPG (blue) - third
    v = cappg[ds]
    ax.bar(center + offsets[2], v, width=bar_width, color=COLOR_CAPPG, zorder=3)
    ax.text(center + offsets[2], v + ylim_top * 0.012, f"{v:.1f}",
            ha="center", va="bottom", fontsize=13, fontweight="bold")

ax.set_xticks(x)
ax.set_xticklabels(DATASETS, fontsize=16)
ax.set_xlabel("Dataset", fontsize=16)
ax.set_ylabel("Execution time (s)", fontsize=16)
ax.set_title("Average Reasoning Execution Time", fontsize=22, fontfamily="cmb10")
ax.set_ylim(0, ylim_top)
ax.tick_params(axis="y", labelsize=16)
ax.grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
ax.set_axisbelow(True)

for spine in ["top", "right"]:
    ax.spines[spine].set_visible(False)

legend_handles = [
    plt.Rectangle((0, 0), 1, 1, color=COLOR_CAPPG),
    plt.Rectangle((0, 0), 1, 1, color=COLOR_METIS),
    plt.Rectangle((0, 0), 1, 1, color=COLOR_KAHIP),
]
ax.legend(legend_handles, ["capPG", "METIS", "KaHIP"], loc="upper right", fontsize=15, frameon=True,
          handlelength=2.4, handleheight=1.1, handletextpad=1.0, labelspacing=0.4, borderpad=0.6)

plt.tight_layout()
plt.savefig("reasoning_results/all_datasets_all_baselines.png", dpi=100)
print("saved")
