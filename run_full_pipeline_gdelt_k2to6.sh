#!/bin/bash
# Full from-scratch GDELT pipeline, k=2,3,4,5,6 sweep, using GDELT's existing
# constraint set (GGD_0069, GGD_0026, GGD_0051, GGD_0046 — all share "Theme"
# as a common anchor, the same "single cohesive cluster" pattern that fixed
# CORDIS's non-monotonic runtime curve).
# Neo4j currently holds CORDIS data, so this reloads it with GDELT first.
# Every stage a downstream stage depends on is in THIS one script, in
# order — including build_whole_parquet.py.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Reload GDELT into Neo4j (gdelt_bulk_import.sh) — Neo4j currently holds CORDIS data ====="
bash gdelt_bulk_import.sh

log "===== STAGE 2: Clear stale coarsening cache (data/) for a true from-scratch coarsening ====="
rm -rf "$PROJECT_ROOT/data"

log "===== STAGE 3: Annotation (run_annotation_fixed.sh) — regenerates output/neo4jExport parquet for GDELT ====="
bash run_annotation_fixed.sh

log "===== STAGE 4: Rebuild nodes_whole.parquet/relations_whole.parquet from fresh annotation output ====="
python3 build_whole_parquet.py

log "===== STAGE 5: pgpartitioner K=2,3,4,5,6 (run_kahip.sh) ====="
bash run_kahip.sh 2 3 4 5 6

log "===== STAGE 6: Reasoning — whole graph -> reasoning_results_final_plots/GDELT/ ====="
bash run_whole_reasoning_gdelt_finalplots.sh

log "===== STAGE 7: Reasoning — per-partition K=2,3,4,5,6 -> reasoning_results_final_plots/GDELT/ ====="
bash run_multi_k_reasoning_gdelt_finalplots.sh

log "===== PIPELINE COMPLETE ====="
