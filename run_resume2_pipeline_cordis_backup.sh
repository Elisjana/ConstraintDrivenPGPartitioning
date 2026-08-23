#!/bin/bash
# Resume from pgpartitioner onward: constraints.jsonl restored to the single
# hand-curated GGD, and the existing nodes_annotated/relations_annotated
# parquet (written 12:48 today) already reflects that single-constraint run,
# so dataparserModule (build-only) and annotation are NOT repeated here.
set -euo pipefail

PROJECT_ROOT="/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning"
cd "$PROJECT_ROOT"

LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

log "===== STAGE A: Rebuild whole-graph parquet mirror (build_whole_parquet.py) ====="
python3 build_whole_parquet.py

log "===== STAGE B: pgpartitioner K=2,4,8,16 — fresh coarsening (run_kahip.sh) ====="
echo "n" | bash run_kahip.sh 2 4 8 16

log "===== STAGE C: Reasoning — whole graph -> reasoning_results_backup/ ====="
bash run_whole_reasoning_cordis_backup.sh

log "===== STAGE D: Reasoning — per-partition K=2,4,8,16 -> reasoning_results_backup/ ====="
bash run_multi_k_reasoning_cordis_backup.sh

log "===== PIPELINE COMPLETE ====="
