#!/bin/bash
# Full from-scratch CORDIS pipeline, k=2,4,6,8,10 sweep, using the validated
# "bridging" constraint set (GGD_0026, GGD_0019, GGD_0022, GGD_0055 — all
# share the same Project->Paper->Coordinator anchor, which eliminated the
# non-monotonic runtime spikes seen with the earlier disjoint-cluster sets).
# Neo4j already holds CORDIS data (dataset itself hasn't changed).
# Every stage that a downstream stage depends on is in THIS one script, in
# order — including build_whole_parquet.py, which was twice mistakenly
# skipped when split across separate "cheap check" vs "full run" scripts.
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

log "===== STAGE 3: pgpartitioner K=2,4,6,8,10 (run_kahip.sh) ====="
bash run_kahip.sh 2 4 6 8 10

log "===== STAGE 4: Reasoning — whole graph -> reasoning_results_final_plots/CORDIS/ ====="
bash run_whole_reasoning_cordis_finalplots.sh

log "===== STAGE 5: Reasoning — per-partition K=2,4,6,8,10 -> reasoning_results_final_plots/CORDIS/ ====="
bash run_multi_k_reasoning_cordis_finalplots.sh

log "===== PIPELINE COMPLETE ====="
