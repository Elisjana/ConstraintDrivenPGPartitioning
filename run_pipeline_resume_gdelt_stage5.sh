#!/bin/bash
# One-off resume of run_full_pipeline_gdelt_2to10.sh from Stage 5 onward.
# Stage 4 (whole-graph reasoning) already completed successfully
# (run_id=run_20260714_213205). Stage 5 (per-k) crashed because the GDELT
# scripts' cleanup step wrongly rm -rf'd the reasoning_shiner symlink target
# (fixed — that line is now removed from both scripts, and the target dir is
# recreated). This script re-runs Stage 5 (per-k reasoning) and Stage 6
# (copy final results).
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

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
