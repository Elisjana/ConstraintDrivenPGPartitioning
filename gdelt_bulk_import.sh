#!/usr/bin/env bash
set -euo pipefail

NEO4J_HOME="${NEO4J_HOME:-$HOME/neo4j-community-4.4.12}"
DATASET="$HOME/ConstraintDrivenPGPartitioning/datasets/GDELT"

NEO4J_DB="neo4j"
NEO4J_USER="neo4j"
NEO4J_PASS="password"

# ── 1) Stop Neo4j ─────────────────────────────────────────────────────────────
echo "Stopping Neo4j..."
"$NEO4J_HOME/bin/neo4j" stop || true
sleep 5

# ── 2) Clean previous database store ─────────────────────────────────────────
echo "Cleaning old database..."
rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB"
rm -rf "$NEO4J_HOME/data/transactions/${NEO4J_DB}"*

# ── 3) Set initial password ───────────────────────────────────────────────────
AUTH_FILE="$NEO4J_HOME/data/dbms/auth"
if [ ! -s "$AUTH_FILE" ]; then
    "$NEO4J_HOME/bin/neo4j-admin" set-initial-password "$NEO4J_PASS" || true
fi

# ── 4) Bulk import ────────────────────────────────────────────────────────────
echo "Running neo4j-admin import for GDELT..."

"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="," \
  --array-delimiter="|" \
  --quote='"' \
  --multiline-fields=true \
  \
  --nodes=Article="$DATASET/article.csv" \
  --nodes=Organization="$DATASET/organization.csv" \
  --nodes=Person="$DATASET/person.csv" \
  --nodes=Location="$DATASET/location.csv" \
  --nodes=Theme="$DATASET/theme.csv" \
  \
  --relationships=MENTIONS="$DATASET/article_MENTIONS_organization.csv" \
  --relationships=MENTIONS="$DATASET/article_MENTIONS_person.csv" \
  --relationships=MENTIONS="$DATASET/article_MENTIONS_location.csv" \
  --relationships=IS_ABOUT="$DATASET/article_IS_ABOUT_theme.csv" \
  \
  --skip-duplicate-nodes=true \
  --skip-bad-relationships=true \
  --bad-tolerance=10000

# ── 5) Start Neo4j ────────────────────────────────────────────────────────────
echo "IMPORT DONE — Starting Neo4j..."
"$NEO4J_HOME/bin/neo4j" start

# ── 6) Wait for Neo4j to be ready ────────────────────────────────────────────
for i in $(seq 1 30); do
  if curl -s http://localhost:7574 > /dev/null 2>&1; then
    echo "Neo4j is ready!"
    break
  fi
  echo "Still waiting... ($i/30)"
  sleep 2
done

"$NEO4J_HOME/bin/neo4j" status
echo ""
echo "═══════════════════════════════════════════════════════"
echo "  Neo4j browser : http://localhost:7574/browser/"
echo "  Bolt           : bolt://localhost:7687"
echo "  User           : $NEO4J_USER  /  Pass: $NEO4J_PASS"
echo "═══════════════════════════════════════════════════════"
echo ""
echo "── Verification queries ────────────────────────────────"
echo "  MATCH (n) RETURN labels(n)[0] AS Label, count(n) AS Count ORDER BY Count DESC;"
echo "  MATCH (a:Article)-[:MENTIONS]->(o:Organization) RETURN a.gkg_record_id, o.name LIMIT 5;"
echo "  MATCH (a:Article)-[:MENTIONS]->(p:Person)       RETURN a.gkg_record_id, p.name LIMIT 5;"
echo "  MATCH (a:Article)-[:MENTIONS]->(l:Location)     RETURN a.gkg_record_id, l.fullName LIMIT 5;"
echo "  MATCH (a:Article)-[:IS_ABOUT]->(t:Theme)        RETURN a.gkg_record_id, t.name LIMIT 5;"
