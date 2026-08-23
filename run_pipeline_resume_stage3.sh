#!/bin/bash
# One-off resume of run_full_pipeline_2to10.sh from Stage 3 onward.
# Stages 0-2 (build, annotation, pgpartitioner k=2,4,6,8,10) already completed
# successfully on 2026-07-14; Stage 3 crashed because nodes_whole.parquet was
# missing (regenerated via build_whole_parquet.py). This script re-runs only
# Stage 3 (whole reasoning), Stage 4 (per-k reasoning), Stage 5 (copy final).
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE 3 (resume): Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_cordis_backup.sh

log "===== STAGE 4 (resume): Reasoning — per-partition K=2,4,6,8,10 (sequential) -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_cordis_2to10.sh

log "===== STAGE 5 (resume): Copy final results/plots -> reasoning_results_final_plots/ ====="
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
DST="$PROJECT_ROOT/reasoning_results_final_plots"
mkdir -p "$DST"
cp -r "$SRC/plots" "$DST/" 2>/dev/null || echo "[WARN] no plots dir at $SRC"
cp -r "$SRC/excel_results" "$DST/" 2>/dev/null || echo "[WARN] no excel_results dir at $SRC"
cp "$SRC"/*.json "$DST/" 2>/dev/null || echo "[WARN] no json files at $SRC"
cp "$SRC/constraints_used.jsonl" "$DST/" 2>/dev/null || echo "[WARN] no constraints_used.jsonl at $SRC"
log "Copied final results from $SRC to $DST"

log "===== PIPELINE COMPLETE (resumed) ====="
