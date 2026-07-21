#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
#  DBLP AMiner V10 → Neo4j 4.4  Offline Bulk Import
#  Uses CSV files produced by dblp_extract.py
#
#  Node files  (in DATASET/) — :ID(...) group names are just import-time
#  cross-reference keys, unrelated to the actual Neo4j :LABEL applied below:
#    papers.csv            :ID(Paper), aminer_id, year:int, doc_type, pdf, doi, title, :LABEL
#    authors.csv           :ID(Author), aminer_id, name, :LABEL
#    organizations.csv     :ID(Organization), name, :LABEL
#    venues.csv            :ID(Venue), aminer_id, name, :LABEL
#    topics.csv            :ID(Topic), name, :LABEL
#
#  Relationship files  (in DATASET/):
#    paper_hasAuthors_author.csv   DBLPPapers  -[DBLPhasAuthors]-> DBLPAuthors
#    author_from_organization.csv  DBLPAuthors -[DBLPFrom]->       DBLPOrganizations
#    paper_publishedIn_venue.csv   DBLPPapers  -[DBLPpublishedIn]->DBLPVenues
#    paper_isAbout_topic.csv       DBLPPapers  -[DBLPisAbout]->    DBLPTopics
#    paper_Cites_paper.csv         DBLPPapers  -[DBLPCites]->      DBLPPapers
#
#  Node/relationship Neo4j labels below are prefixed/pluralized (DBLPPapers,
#  not Paper) to match the naming convention already used throughout the
#  mined GGD catalog (constraints/DBLP/GGDs/ggd*.txt — e.g. "Label:DBLPVenues")
#  and therefore constraints.jsonl, since ConstraintSerializer.stripPrefix
#  deliberately does NOT strip the "DBLP" prefix (unlike CORDIS's "Cordis"
#  prefix, which CORDIS's actual Neo4j schema doesn't have).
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
echo "  MATCH (p:DBLPPapers)-[r:DBLPhasAuthors]->(a:DBLPAuthors) RETURN p.title, a.name LIMIT 10;"
echo "  MATCH (p:DBLPPapers)-[:DBLPCites]->(p2:DBLPPapers) RETURN p.title, p2.title LIMIT 10;"
