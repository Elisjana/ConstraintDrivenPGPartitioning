#!/bin/bash
# Full from-scratch CORDIS pipeline for the new 4-constraint set
# (GGD_0034, GGD_0014, GGD_0015, GGD_0033). Mirrors
# run_full_pipeline_cordis_backup.sh's stage order, with two changes:
#   - dataparserModule is compiled only, never run (constraints.jsonl is
#     hand-curated; running Main would regenerate/overwrite it)
#   - reasoning output goes to reasoning_results_final_plots/CORDIS/ instead
#     of reasoning_results_backup/, so the final-plots snapshot updates in
#     place while LDBC/GDELT's snapshots stay untouched
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Reload CORDIS into Neo4j (cordis_bulk_import.sh) — Neo4j currently holds DBLP data ====="
bash cordis_bulk_import.sh

log "===== STAGE 2: Clear stale coarsening cache (data/) for a true from-scratch coarsening ====="
rm -rf "$PROJECT_ROOT/data"

log "===== STAGE 3: Annotation (run_annotation_fixed.sh) — regenerates output/neo4jExport parquet for CORDIS ====="
bash run_annotation_fixed.sh

log "===== STAGE 4: pgpartitioner K=2,4,6,8,10 (run_kahip.sh) ====="
bash run_kahip.sh 2 4 6 8 10

log "===== STAGE 5: Reasoning — whole graph -> reasoning_results_final_plots/CORDIS/ ====="
bash run_whole_reasoning_cordis_finalplots.sh

log "===== STAGE 6: Reasoning — per-partition K=2,4,6,8,10 -> reasoning_results_final_plots/CORDIS/ ====="
bash run_multi_k_reasoning_cordis_finalplots.sh

log "===== PIPELINE COMPLETE ====="
