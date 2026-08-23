#!/bin/bash
# Full from-scratch LDBC pipeline, k=2,3,4,5,6 sweep, using LDBC's existing
# hand-curated constraint set (GGD_0222, GGD_0200, GGD_0195, GGD_0221 — all
# anchored on "Organisation", the same "single cohesive cluster" pattern
# already confirmed clean/monotonic for LDBC).
# Neo4j currently holds GDELT data, so this reloads it with LDBC first.
# dataparserModule is build-only (constraints.jsonl is hand-curated — running
# Main would regenerate/overwrite it).
# Every stage a downstream stage depends on is in THIS one script, in
# order — including build_whole_parquet.py.
# Writes results directly to reasoning_results_final_plots/LDBC/ — never
# touches reasoning_results_backup, never deletes/overwrites anything
# already in reasoning_results_final_plots.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Reload LDBC into Neo4j (ldbc_bulk_import.sh) — Neo4j currently holds GDELT data ====="
bash ldbc_bulk_import.sh

log "===== STAGE 2: Clear stale coarsening cache (data/) and prior parquet for a true from-scratch run ====="
rm -rf "$PROJECT_ROOT/data"
rm -rf "$PROJECT_ROOT/output/neo4jExport"

log "===== STAGE 3: Annotation (run_annotation_fixed.sh) — regenerates output/neo4jExport parquet for LDBC ====="
bash run_annotation_fixed.sh

log "===== STAGE 4: Rebuild nodes_whole.parquet/relations_whole.parquet from fresh annotation output ====="
python3 build_whole_parquet.py

log "===== STAGE 5: pgpartitioner K=2,3,4,5,6 (run_kahip.sh) ====="
echo "y" | bash run_kahip.sh 2 3 4 5 6

log "===== STAGE 6: Reasoning — whole graph -> reasoning_results_final_plots/LDBC/ ====="
bash run_whole_reasoning_ldbc_finalplots.sh

log "===== STAGE 7: Reasoning — per-partition K=2,3,4,5,6 -> reasoning_results_final_plots/LDBC/ ====="
bash run_multi_k_reasoning_ldbc_finalplots.sh

log "===== PIPELINE COMPLETE ====="
