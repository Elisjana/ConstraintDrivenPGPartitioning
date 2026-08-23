#!/bin/bash
# One-off resume of run_full_pipeline_gdelt_2to10.sh from Stage 4 onward.
# Stages 0-3 (build, annotation, pgpartitioner k=2,4,6,8,10, build_whole_parquet)
# already completed successfully. Stage 4 crashed because the run-id-reuse
# logic picked a leftover CORDIS run_id (fixed in shinerModule/Main.scala,
# rebuilt). This script re-runs Stage 4 (whole reasoning), Stage 5 (per-k),
# Stage 6 (copy final results).
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 4 (resume): Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_gdelt_backup.sh

log "===== STAGE 5 (resume): Reasoning — per-partition K=2,4,6,8,10 (sequential) -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_gdelt_2to10.sh

log "===== STAGE 6 (resume): Copy final results/plots -> reasoning_results_final_plots/GDELT/ ====="
DATASET="GDELT"
CONSTRAINTS_JSONL="$PROJECT_ROOT/JsonOutput/gdelt/v1/constraints.jsonl"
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

log "===== PIPELINE COMPLETE (resumed) ====="
