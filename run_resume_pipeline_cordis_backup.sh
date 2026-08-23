#!/bin/bash
# Resume after constraints.jsonl was found truncated to 1 GGD (accidental edit).
# Regenerates the full constraint set from source, redoes annotation (which had
# run against the broken 1-GGD file), rebuilds the whole-graph parquet mirror,
# then re-coarsens (data/ was already wiped) and continues pgpartitioner +
# reasoning. Build (Stage 0) already succeeded earlier and sources haven't
# changed, so it is not repeated here.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE R1: Regenerate constraints.jsonl from source GGDs (dataparserModule.Main) ====="
bash run_java11_dataparser.sh

N_CONSTRAINTS=$(wc -l < JsonOutput/cordis/v1/constraints.jsonl)
log "constraints.jsonl now has $N_CONSTRAINTS line(s)"
if [ "$N_CONSTRAINTS" -lt 2 ]; then
  echo "[FATAL] constraints.jsonl still has fewer than 2 constraints after regeneration — aborting." >&2
  exit 1
fi

log "===== STAGE R2: Re-run annotation with full constraint set (run_annotation_fixed.sh) ====="
bash run_annotation_fixed.sh

log "===== STAGE R3: Rebuild whole-graph parquet mirror (build_whole_parquet.py) ====="
python3 build_whole_parquet.py

log "===== STAGE R4: pgpartitioner K=2,4,8,16 — fresh coarsening (run_kahip.sh) ====="
echo "n" | bash run_kahip.sh 2 4 8 16

log "===== STAGE R5: Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_cordis_backup.sh

log "===== STAGE R6: Reasoning — per-partition K=2,4,8,16 -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_cordis_backup.sh

log "===== PIPELINE COMPLETE ====="
