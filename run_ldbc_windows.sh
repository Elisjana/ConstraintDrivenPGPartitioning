#!/bin/bash
set -euo pipefail

#set -x    # <— add this line here to print each command

# ---------- CONFIG ----------
ROOT_DIR="/c/Projects/PhD/ConstraintDrivenPGPartitioning"
PROJECT_DIR="$ROOT_DIR"
DATASETS_DIR="$PROJECT_DIR/datasets/LDBC/original"

NEO4J_ZIP="neo4j-community-4.4.12-windows.zip"
NEO4J_VERSION="neo4j-community-4.4.12"
NEO4J_DIR="$NEO4J_VERSION"

NEO4J_PORT=7687
NEO4J_PASSWORD="password"
OUTPUT_BASE_DIR="$PROJECT_DIR/output"

mkdir -p "$OUTPUT_BASE_DIR"

to_win() { cygpath -w "$1"; }

# -------- Sanity checks --------
[ -d "$DATASETS_DIR" ] || { echo "ERROR: missing $DATASETS_DIR"; exit 1; }
[ -f "$NEO4J_ZIP" ]    || { echo "ERROR: put $NEO4J_ZIP in $(pwd)"; exit 1; }
[ -f "$DATASETS_DIR/person_0_0.csv" ] || { echo "ERROR: CSVs not found in $DATASETS_DIR"; exit 1; }

# -------- Helpers --------
wait_for_bolt () {
  local timeout_s=120
  powershell.exe -NoProfile -Command "
    \$deadline = (Get-Date).AddSeconds($timeout_s);
    while ((Get-Date) -lt \$deadline) {
      if ((Test-NetConnection -ComputerName 127.0.0.1 -Port $NEO4J_PORT).TcpTestSucceeded) { exit 0 }
      Start-Sleep -Seconds 2
    }
    Write-Host 'Neo4j did not open port $NEO4J_PORT in time'; exit 1
  "
}

free_port () {
  powershell.exe -NoProfile -Command "
    \$c = Get-NetTCPConnection -LocalPort $NEO4J_PORT -ErrorAction SilentlyContinue
    if (\$c) { Stop-Process -Id \$c.OwningProcess -Force -ErrorAction SilentlyContinue }
  " >/dev/null 2>&1 || true
}



# -------- Neo4j cleaning folder --------
echo "Stopping any previous Neo4j and cleaning folder..."

to_win() { cygpath -w "$1"; }
winNeo4jDir="$(to_win "$NEO4J_DIR")"

# Try a clean stop if Neo4j exists
if [ -f "$NEO4J_DIR/bin/neo4j.bat" ]; then
  powershell.exe -NoProfile -Command "& '$winNeo4jDir\\bin\\neo4j.bat' stop" || true
fi

# Kill any java started from this Neo4j folder (ignore errors)
powershell.exe -NoProfile -Command "
  Get-Process java -ErrorAction SilentlyContinue |
    Where-Object { \$_.Path -like '$winNeo4jDir*' } |
    ForEach-Object { Stop-Process -Id \$_.Id -Force -ErrorAction SilentlyContinue }
" > /dev/null 2>&1 || true

# Free web/bolt ports (ignore errors)
powershell.exe -NoProfile -Command "
  foreach (\$p in 7474,7687) {
    \$c = Get-NetTCPConnection -LocalPort \$p -ErrorAction SilentlyContinue
    if (\$c) { Stop-Process -Id \$c.OwningProcess -Force -ErrorAction SilentlyContinue }
  }
" > /dev/null 2>&1 || true

# Remove Neo4j folder if present (ignore errors)
if [ -d "$NEO4J_DIR" ]; then
  powershell.exe -NoProfile -Command "Remove-Item -LiteralPath '$(to_win "$NEO4J_DIR")' -Recurse -Force -ErrorAction SilentlyContinue; exit 0" || true
fi

echo "Extracting Neo4j from $NEO4J_ZIP..."
unzip -q "$NEO4J_ZIP"




# Set password (safe to try repeatedly)
"$NEO4J_DIR/bin/neo4j-admin.bat" set-initial-password "$NEO4J_PASSWORD" || true

# -------- Offline import via temporary PowerShell script --------
echo "Importing CSV into Neo4j (offline)..."
winNeo4jDir="$(to_win "$NEO4J_DIR")"
winDataDir="$(to_win "$DATASETS_DIR")"
adminBat="$winNeo4jDir\\bin\\neo4j-admin.bat"

tmp_ps1_unix="$PROJECT_DIR/import_$(date +%s)_$RANDOM.ps1"
tmp_ps1_win="$(to_win "$tmp_ps1_unix")"

# --- create the temp PowerShell script (no param(), use $args) ---
cat > "$tmp_ps1_unix" <<'PS'
$ErrorActionPreference = "Stop"

$AdminBat = $args[0]
$DataDir  = $args[1]

& "$AdminBat" import --database=neo4j --delimiter="|" --high-io=true --id-type=INTEGER --read-buffer-size=128M --skip-duplicate-nodes=true --skip-bad-relationships=true --bad-tolerance=1000000 `
  --nodes=Comment     ="$DataDir\comment_0_0.csv" `
  --nodes=Forum       ="$DataDir\forum_0_0.csv" `
  --nodes=Person      ="$DataDir\person_0_0.csv" `
  --nodes=Post        ="$DataDir\post_0_0.csv" `
  --nodes=Place       ="$DataDir\place_0_0.csv" `
  --nodes=Organisation="$DataDir\organisation_0_0.csv" `
  --nodes=TagClass    ="$DataDir\tagclass_0_0.csv" `
  --nodes=Tag         ="$DataDir\tag_0_0.csv" `
  --relationships=HAS_CREATOR     ="$DataDir\comment_hasCreator_person_0_0.csv" `
  --relationships=HAS_TAG         ="$DataDir\comment_hasTag_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="$DataDir\comment_isLocatedIn_place_0_0.csv" `
  --relationships=REPLY_OF        ="$DataDir\comment_replyOf_comment_0_0.csv" `
  --relationships=REPLY_OF        ="$DataDir\comment_replyOf_post_0_0.csv" `
  --relationships=CONTAINER_OF    ="$DataDir\forum_containerOf_post_0_0.csv" `
  --relationships=HAS_MEMBER      ="$DataDir\forum_hasMember_person_0_0.csv" `
  --relationships=HAS_MODERATOR   ="$DataDir\forum_hasModerator_person_0_0.csv" `
  --relationships=HAS_TAG         ="$DataDir\forum_hasTag_tag_0_0.csv" `
  --relationships=HAS_INTEREST    ="$DataDir\person_hasInterest_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="$DataDir\person_isLocatedIn_place_0_0.csv" `
  --relationships=KNOWS           ="$DataDir\person_knows_person_0_0.csv" `
  --relationships=LIKES           ="$DataDir\person_likes_comment_0_0.csv" `
  --relationships=LIKES           ="$DataDir\person_likes_post_0_0.csv" `
  --relationships=STUDIES_AT      ="$DataDir\person_studyAt_organisation_0_0.csv" `
  --relationships=WORKS_AT        ="$DataDir\person_workAt_organisation_0_0.csv" `
  --relationships=HAS_CREATOR     ="$DataDir\post_hasCreator_person_0_0.csv" `
  --relationships=HAS_TAG         ="$DataDir\post_hasTag_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="$DataDir\post_isLocatedIn_place_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="$DataDir\organisation_isLocatedIn_place_0_0.csv" `
  --relationships=IS_PART_OF      ="$DataDir\place_isPartOf_place_0_0.csv" `
  --relationships=HAS_TYPE        ="$DataDir\tag_hasType_tagclass_0_0.csv" `
  --relationships=IS_SUBCLASS_OF  ="$DataDir\tagclass_isSubclassOf_tagclass_0_0.csv"
PS

# run the importer
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$tmp_ps1_win" "$adminBat" "$winDataDir"
rm -f "$tmp_ps1_unix"

# -------- Start, wait, cypher, stop --------
echo "Starting Neo4j..."
powershell.exe -NoProfile -Command "& '$winNeo4jDir\\bin\\neo4j.bat' console"

echo "Waiting for Bolt on :$NEO4J_PORT..."
wait_for_bolt

echo "Saving original labels..."
powershell.exe -NoProfile -Command "& '$winNeo4jDir\\bin\\cypher-shell.bat' -u neo4j -p '$NEO4J_PASSWORD' \"CALL { MATCH (n) SET n.original_label = labels(n) } IN TRANSACTIONS OF 1000 ROWS\""

echo "Stopping Neo4j..."
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "Unblock-File -LiteralPath '$tmp_ps1_win'" || true
free_port

echo "DONE. Open http://localhost:7474/browser/ (neo4j / $NEO4J_PASSWORD) to verify."