#!/usr/bin/env bash
set -euo pipefail

NEO4J_HOME="${NEO4J_HOME:-$HOME/neo4j-community-4.4.12}"
DATASET="${DATASET:-$HOME/ConstraintDrivenPGPartitioning/datasets/CORDIS}"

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
echo "Running neo4j-admin import for CORDIS..."

"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="|" \
  --array-delimiter=";" \
  --quote='"' \
  --multiline-fields=true \
  \
  --nodes=Project="$DATASET/project_0_0.csv" \
  --nodes=Organization="$DATASET/organizations_0_0.csv" \
  --nodes=Coordinator="$DATASET/coordinator_0_0.csv" \
  --nodes=Paper="$DATASET/paper_0_0.csv" \
  --nodes=Topics="$DATASET/topics_0_0.csv" \
  --nodes=Author="$DATASET/author_0_0.csv" \
  --nodes=Journal="$DATASET/journal_0_0.csv" \
  --nodes=Keywords="$DATASET/keywords_0_0.csv" \
  --nodes=Call="$DATASET/call_0_0.csv" \
  --nodes=Country="$DATASET/country_0_0.csv" \
  --nodes=Type="$DATASET/type_0_0.csv" \
  \
  --relationships=partOf="$DATASET/organizations_partOf_project_0_0.csv" \
  --relationships=hasType="$DATASET/organizations_hasType_type_0_0.csv" \
  --relationships=participatesIn="$DATASET/country_participatesIn_project_0_0.csv" \
  --relationships=projAbout="$DATASET/project_projAbout_topics_0_0.csv" \
  --relationships=hasPublication="$DATASET/project_hasPublication_paper_0_0.csv" \
  --relationships=hasCoordinator="$DATASET/project_hasCoordinator_coordinator_0_0.csv" \
  --relationships=hasCall="$DATASET/project_hasCall_call_0_0.csv" \
  --relationships=hasKeyword="$DATASET/project_hasKeyword_keywords_0_0.csv" \
  --relationships=isAbout="$DATASET/project_hasKeyword_keywords_0_0.csv" \
  --relationships=publishedIn="$DATASET/paper_publishedIn_journal_0_0.csv" \
  --relationships=hasAuthor="$DATASET/paper_hasAuthor_author_0_0.csv" \
  --relationships=pubAbout="$DATASET/paper_pubAbout_topics_0_0.csv" \
  --relationships=fromCountry="$DATASET/coordinator_fromCountry_country_0_0.csv" \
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
echo "  MATCH (o:Organization)-[:partOf]->(p:Project) RETURN o.name, p.title LIMIT 5;"
echo "  MATCH (p:Project)-[:hasKeyword]->(k:Keywords) RETURN p.acronym, k.name LIMIT 5;"
echo "  MATCH (paper:Paper)-[:hasAuthor]->(a:Author) RETURN paper.title, a.name LIMIT 5;"
