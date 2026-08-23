#!/bin/bash
# Full CORDIS pipeline run to validate the reasoning warm-up fix.
# dataparserModule: build only (constraints.jsonl is hand-curated right now,
#   do NOT run Main or it will be regenerated from constraints/CORDIS/GGDs).
# annotation -> pgpartitioner (k=2,4,8,16) -> reasoning (whole, then k=2,4,8,16).
# Reasoning output goes to reasoning_results_backup/ so reasoning_results/
# (pre-fix baseline) stays untouched for comparison.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 0: Build (dataparserModule compile-only; annotation/pgpartitioner/shiner assembly) ====="
sbt "dataparserModule/compile" "annotationModule/assembly" "pgpartitioner/assembly" "shinerModule/assembly"

log "===== STAGE 1: Annotation (run_annotation_fixed.sh) ====="
bash run_annotation_fixed.sh

log "===== STAGE 2: pgpartitioner K=2,4,8,16 (run_kahip.sh) ====="
echo "n" | bash run_kahip.sh 2 4 8 16

log "===== STAGE 3: Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_cordis_backup.sh

log "===== STAGE 4: Reasoning — per-partition K=2,4,8,16 -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_cordis_backup.sh

log "===== PIPELINE COMPLETE ====="
