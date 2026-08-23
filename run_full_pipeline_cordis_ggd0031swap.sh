#!/bin/bash
# Full from-scratch CORDIS pipeline for the GGD_0034/GGD_0014/GGD_0015/GGD_0031
# constraint set. Same stage order as run_full_pipeline_cordis_fresh_4constraints.sh,
# but Neo4j already holds CORDIS data (verified before launch), so no bulk-import
# stage here. Includes the build_whole_parquet.py step that was missing from the
# first run and caused whole-graph reasoning to read stale DBLP parquet.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Clear stale coarsening cache (data/) for a true from-scratch coarsening ====="
rm -rf "$PROJECT_ROOT/data"

log "===== STAGE 2: Annotation (run_annotation_fixed.sh) — regenerates output/neo4jExport parquet for CORDIS ====="
bash run_annotation_fixed.sh

log "===== STAGE 3: Rebuild nodes_whole.parquet/relations_whole.parquet from fresh annotation output ====="
python3 build_whole_parquet.py

log "===== STAGE 4: pgpartitioner K=2,4,6,8,10 (run_kahip.sh) ====="
bash run_kahip.sh 2 4 6 8 10

log "===== STAGE 5: Reasoning — whole graph -> reasoning_results_final_plots/CORDIS/ ====="
bash run_whole_reasoning_cordis_finalplots.sh

log "===== STAGE 6: Reasoning — per-partition K=2,4,6,8,10 -> reasoning_results_final_plots/CORDIS/ ====="
bash run_multi_k_reasoning_cordis_finalplots.sh

log "===== PIPELINE COMPLETE ====="
