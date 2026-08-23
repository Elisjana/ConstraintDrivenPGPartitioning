#!/bin/bash
# Full CORDIS pipeline, K=2,4,6,8,10, sequential per-partition reasoning.
# dataparserModule: build only (constraints.jsonl is hand-curated right now,
#   do NOT run Main or it will be regenerated from constraints/CORDIS/GGDs).
# annotation -> pgpartitioner (k=2,4,6,8,10) -> reasoning (whole, then
# k=2,4,6,8,10). Reasoning output goes to reasoning_results_backup/, and a
# copy of the final plots/excel/json for the active constraint tag is placed
# in reasoning_results_final_plots/ at the end.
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

log "===== STAGE 2: pgpartitioner K=2,4,6,8,10 (run_kahip.sh) ====="
echo "n" | bash run_kahip.sh 2 4 6 8 10

log "===== STAGE 3: Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_cordis_backup.sh

log "===== STAGE 4: Reasoning — per-partition K=2,4,6,8,10 (sequential) -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_cordis_2to10.sh

log "===== STAGE 5: Copy final results/plots -> reasoning_results_final_plots/CORDIS/ ====="
DATASET="CORDIS"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/cordis/v1/constraints.jsonl"
CONSTRAINT_TAG=$(python3 -c "
import json
ids = []
with open('$CONSTRAINTS_JSONL') as f:
    for line in f:
        line = line.strip()
        if line:
            ids.append(json.loads(line).get('id', '?'))
print('+'.join(ids) if ids else 'unknown')
")
SRC="$PROJECT_ROOT/reasoning_results_backup/$CONSTRAINT_TAG"
DST="$PROJECT_ROOT/reasoning_results_final_plots/$DATASET"
mkdir -p "$DST"
cp -r "$SRC/plots" "$DST/" 2>/dev/null || echo "[WARN] no plots dir at $SRC"
cp -r "$SRC/excel_results" "$DST/" 2>/dev/null || echo "[WARN] no excel_results dir at $SRC"
cp "$SRC"/*.json "$DST/" 2>/dev/null || echo "[WARN] no json files at $SRC"
cp "$SRC/constraints_used.jsonl" "$DST/" 2>/dev/null || echo "[WARN] no constraints_used.jsonl at $SRC"
log "Copied final results from $SRC to $DST"

log "===== PIPELINE COMPLETE ====="
