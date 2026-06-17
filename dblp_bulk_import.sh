#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
#  DBLP AMiner V10 → Neo4j 4.4  Offline Bulk Import
#  Uses CSV files produced by dblp_extract.py
#
#  Node files  (in DATASET/):
#    papers.csv            :ID(Paper), aminer_id, year:int, doc_type, pdf, doi, title, :LABEL
#    authors.csv           :ID(Author), aminer_id, name, :LABEL
#    organizations.csv     :ID(Organization), name, :LABEL
#    venues.csv            :ID(Venue), aminer_id, name, :LABEL
#    topics.csv            :ID(Topic), name, :LABEL
#
#  Relationship files  (in DATASET/):
#    paper_hasAuthors_author.csv   Paper  -[hasAuthors]->  Author
#    author_from_organization.csv  Author -[from]->        Organization
#    paper_publishedIn_venue.csv   Paper  -[publishedIn]-> Venue
#    paper_isAbout_topic.csv       Paper  -[isAbout]->     Topic
#    paper_Cites_paper.csv         Paper  -[Cites]->       Paper
# =============================================================================

NEO4J_HOME="${NEO4J_HOME:-$HOME/neo4j-community-4.4.12}"
DATASET="$HOME/ConstraintDrivenPGPartitioning/datasets/DBLP"
NEO4J_DB="neo4j"

echo "DATASET : $DATASET"
echo "NEO4J   : $NEO4J_HOME"

# ── Sanity: confirm all CSVs exist ──────────────────────────────────────────
for f in \
    papers.csv authors.csv organizations.csv venues.csv topics.csv \
    papers_hasAuthors_authors.csv authors_from_organizations.csv \
    papers_publishedIn_venues.csv papers_isAbout_topics.csv papers_Cites_papers.csv
do
    [ -f "$DATASET/$f" ] || { echo "ERROR: missing $DATASET/$f"; exit 1; }
done
echo "All CSV files found."

# ── Stop Neo4j ───────────────────────────────────────────────────────────────
echo "Stopping Neo4j..."
"$NEO4J_HOME/bin/neo4j" stop || true
sleep 5

# ── Clean old database ───────────────────────────────────────────────────────
rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB"
rm -rf "$NEO4J_HOME/data/transactions/${NEO4J_DB}"*

# ── Bulk import ──────────────────────────────────────────────────────────────
echo "Running neo4j-admin import..."
"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="," \
  --quote='"' \
  --multiline-fields=true \
  \
  --nodes=Paper="$DATASET/papers.csv" \
  --nodes=Author="$DATASET/authors.csv" \
  --nodes=Organization="$DATASET/organizations.csv" \
  --nodes=Venue="$DATASET/venues.csv" \
  --nodes=Topic="$DATASET/topics.csv" \
  \
  --relationships=hasAuthors="$DATASET/papers_hasAuthors_authors.csv" \
  --relationships=from="$DATASET/authors_from_organizations.csv" \
  --relationships=publishedIn="$DATASET/papers_publishedIn_venues.csv" \
  --relationships=isAbout="$DATASET/papers_isAbout_topics.csv" \
  --relationships=Cites="$DATASET/papers_Cites_papers.csv" \
  \
  --skip-duplicate-nodes=true \
  --skip-bad-relationships=true \
  --bad-tolerance=100000

echo "Import complete."

# ── Start Neo4j ──────────────────────────────────────────────────────────────
echo "Starting Neo4j..."
"$NEO4J_HOME/bin/neo4j" start

# ── Wait until ready ─────────────────────────────────────────────────────────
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
echo "  MATCH (p:Paper)-[r:hasAuthors]->(a:Author) RETURN p.title, a.name LIMIT 10;"
echo "  MATCH (p:Paper)-[:Cites]->(p2:Paper) RETURN p.title, p2.title LIMIT 10;"
