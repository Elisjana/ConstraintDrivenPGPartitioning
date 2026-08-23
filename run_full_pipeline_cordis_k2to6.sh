#!/bin/bash
# Full from-scratch CORDIS pipeline for the k=2,3,4,5,6 sweep (constraints
# unchanged: GGD_0034, GGD_0014, GGD_0015, GGD_0031). Neo4j already holds
# CORDIS data (no reload needed — dataset itself hasn't changed, only k).
# All previous parquet/coarsening-cache state was cleared upfront (before this
# script was launched), so every stage below regenerates fully from scratch.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Annotation (run_annotation_fixed.sh) — regenerates output/neo4jExport parquet for CORDIS ====="
bash run_annotation_fixed.sh

log "===== STAGE 2: Rebuild nodes_whole.parquet/relations_whole.parquet from fresh annotation output ====="
python3 build_whole_parquet.py

log "===== STAGE 3: pgpartitioner K=2,3,4,5,6 (run_kahip.sh) ====="
bash run_kahip.sh 2 3 4 5 6

log "===== STAGE 4: Reasoning — whole graph -> reasoning_results_final_plots/CORDIS/ ====="
bash run_whole_reasoning_cordis_finalplots.sh

log "===== STAGE 5: Reasoning — per-partition K=2,3,4,5,6 -> reasoning_results_final_plots/CORDIS/ ====="
bash run_multi_k_reasoning_cordis_finalplots.sh

log "===== PIPELINE COMPLETE ====="
