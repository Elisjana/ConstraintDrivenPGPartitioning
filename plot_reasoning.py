#!/usr/bin/env python3

import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
from pathlib import Path

# ============================================================
# 1. PATHS & CONFIG
# ============================================================
EXPERIMENTS_ROOT = Path("/home/yelisjana/ConstraintDrivenPGPartitioning/reasoning_shiner/experiments")
METRICS_CSV = EXPERIMENTS_ROOT / "metrics_summary.csv"
COMPARISON_CSV = EXPERIMENTS_ROOT / "comparison_summary.csv"
OUTPUT_DIR = EXPERIMENTS_ROOT / "plots"

# Elegant Modern Palette (Tailwind-inspired)
# Amber, Red, Indigo, Emerald, Rose, Violet
PALETTE = ["#F59E0B", "#EF4444", "#6366F1", "#10B981", "#F43F5E", "#8B5CF6"]

plt.rcParams.update({
    "font.family": "serif",
    "font.size": 11,
    "axes.linewidth": 1.2,
    "axes.edgecolor": "#334155",
    "axes.labelcolor": "#334155",
    "xtick.color": "#475569",
    "ytick.color": "#475569",
    "savefig.bbox": "tight",
    "figure.dpi": 300
})

# ============================================================
# 2. PLOTTING FUNCTIONS
# ============================================================

def style_ax(ax):
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.grid(axis='y', linestyle='--', alpha=0.2, color='#94A3B8')
    ax.set_axisbelow(True)

def plot_partition_distribution(df, filename):
    """Plot 1: Distribution with individual elegant colors."""
    parts = df[df['mode'].str.contains('per_partition:')].copy()
    if parts.empty: return
    
    parts['ID'] = parts['mode'].str.split(':').str[-1].astype(int)
    parts = parts.sort_values('ID')
    
    fig, ax = plt.subplots(figsize=(9, 5))
    colors = [PALETTE[i % len(PALETTE)] for i in range(len(parts))]
    
    bars = ax.bar(parts['ID'].astype(str), parts['runtimeSeconds'], 
                  color=colors, edgecolor='white', linewidth=1)
    
    ax.set_title("Inference Time per Partition", fontweight='bold', pad=20, fontsize=14)
    ax.set_ylabel("Execution Time (Seconds)")
    ax.set_xlabel("Partition ID")
    style_ax(ax)
    
    # Value labels
    for bar in bars:
        h = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2, h + (h*0.01), f'{h:.1f}s', 
                ha='center', va='bottom', fontsize=9, color="#475569")

    plt.savefig(OUTPUT_DIR / filename)
    plt.close()

def plot_runtime_comparison(row, filename):
    """Plot 2: Runtime Comparison (Seconds)."""
    fig, ax = plt.subplots(figsize=(5, 5))
    vals = [row['wholeRuntimeSeconds'], row['partitionTotalRuntimeSeconds']]
    labels = ['Whole Graph', 'Partitioned']
    
    # Using Amber and Red as requested
    bars = ax.bar(labels, vals, color=[PALETTE[0], PALETTE[1]], 
                  edgecolor='white', linewidth=2, width=0.6)
    
    ax.set_title("Total Execution Time", fontweight='bold', pad=20, fontsize=14)
    ax.set_ylabel("Seconds")
    style_ax(ax)
    
    for bar in bars:
        h = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2, h + (h*0.01), f'{h:.2f}s', 
                ha='center', va='bottom', fontweight='bold', fontsize=10)

    plt.savefig(OUTPUT_DIR / filename)
    plt.close()

def plot_closure_comparison(row, filename):
    """Plot 3: Fact Generation Comparison."""
    fig, ax = plt.subplots(figsize=(5, 5))
    whole_cl = row['wholeNewNodes'] + row['wholeNewEdges']
    part_cl = row['partitionTotalNewNodes'] + row['partitionTotalNewEdges']
    
    vals = [whole_cl, part_cl]
    labels = ['Whole Graph', 'Partitioned']
    
    # Using Indigo and Emerald for a distinct look
    bars = ax.bar(labels, vals, color=[PALETTE[2], PALETTE[3]], 
                  edgecolor='white', linewidth=2, width=0.6)
    
    ax.set_title("Fact Generation (Closure)", fontweight='bold', pad=20, fontsize=14)
    ax.set_ylabel("Number of Facts")
    style_ax(ax)
    
    for bar in bars:
        h = bar.get_height()
        label = f'{int(h):,}' if h >= 1000 else f'{int(h)}'
        ax.text(bar.get_x() + bar.get_width()/2, h + (h*0.01), label, 
                ha='center', va='bottom', fontweight='bold', fontsize=10)

    plt.savefig(OUTPUT_DIR / filename)
    plt.close()

# ============================================================
# 3. RUNNER
# ============================================================
def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    
    try:
        if not METRICS_CSV.exists() or not COMPARISON_CSV.exists():
            print(f"Error: CSV files not found in {EXPERIMENTS_ROOT}")
            return

        metrics_df = pd.read_csv(METRICS_CSV)
        comp_df = pd.read_csv(COMPARISON_CSV)
        
        # 1. Multi-color Distribution
        plot_partition_distribution(metrics_df, "partition_distribution.png")
        
        # 2. & 3. Comparisons using Amber/Red/Indigo
        if not comp_df.empty:
            latest = comp_df.iloc[-1]
            plot_runtime_comparison(latest, "execution_time_seconds.png")
            plot_closure_comparison(latest, "closure_comparison.png")
            
        print(f"Success! Elegant plots saved in: {OUTPUT_DIR}")
        
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    main()