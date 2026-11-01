#!/usr/bin/env bash
set -euo pipefail


NEO4J_HOME="${NEO4J_HOME:-$HOME/neo4j-community-4.4.12}"
DATASET="${1:-$HOME/ConstraintDrivenPGPartitioning/datasets/DBLP_SMALL}"
NEO4J_DB="neo4j"

echo "DATASET : $DATASET"
echo "NEO4J   : $NEO4J_HOME"

for f in \
    papers.csv authors.csv organizations.csv venues.csv topics.csv \
    papers_hasAuthors_authors.csv authors_from_organizations.csv \
    papers_publishedIn_venues.csv papers_isAbout_topics.csv papers_Cites_papers.csv
do
    [ -f "$DATASET/$f" ] || { echo "ERROR: missing $DATASET/$f"; exit 1; }
done
echo "All CSV files found."

echo "Stopping Neo4j..."
"$NEO4J_HOME/bin/neo4j" stop || true
sleep 5

rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB"
rm -rf "$NEO4J_HOME/data/transactions/${NEO4J_DB}"*

echo "Running neo4j-admin import..."
"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="," \
  --quote='"' \
  --multiline-fields=true \
  \
  --nodes="$DATASET/papers.csv" \
  --nodes="$DATASET/authors.csv" \
  --nodes="$DATASET/organizations.csv" \
  --nodes="$DATASET/venues.csv" \
  --nodes="$DATASET/topics.csv" \
  \
  --relationships="$DATASET/papers_hasAuthors_authors.csv" \
  --relationships="$DATASET/authors_from_organizations.csv" \
  --relationships="$DATASET/papers_publishedIn_venues.csv" \
  --relationships="$DATASET/papers_isAbout_topics.csv" \
  --relationships="$DATASET/papers_Cites_papers.csv" \
  \
  --skip-duplicate-nodes=true \
  --skip-bad-relationships=true \
  --bad-tolerance=100000

echo "Import complete."

echo "Starting Neo4j..."
"$NEO4J_HOME/bin/neo4j" start

echo "Waiting for Neo4j..."
for i in $(seq 1 40); do
    if curl -s http://localhost:7574 > /dev/null 2>&1; then
        echo "Neo4j is ready."; break
    fi
    echo "  ($i/40)..."; sleep 3
done

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  DBLP loaded into Neo4j"
echo "  Browser : http://localhost:7574/browser/"
echo "════════════════════════════════════════════════════════════"
echo ""
echo "Sample Cypher queries:"
echo "  MATCH (n) RETURN labels(n)[0] AS Label, count(n) AS Count ORDER BY Count DESC;"
echo "  MATCH (p:DBLPPapers)-[r:DBLPhasAuthors]->(a:DBLPAuthors) RETURN p.title, a.name LIMIT 10;"
echo "  MATCH (p:DBLPPapers)-[:DBLPCites]->(p2:DBLPPapers) RETURN p.title, p2.title LIMIT 10;"
