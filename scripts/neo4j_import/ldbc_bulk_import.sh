#!/usr/bin/env bash
set -euo pipefail
set -x
 
NEO4J_HOME="${NEO4J_HOME:-$HOME/neo4j-community-4.4.12}"
DATASET="${1:-$HOME/ConstraintDrivenPGPartitioning/datasets/LDBC/v1}"
[ -d "$DATASET" ] || { echo "LDBC folder not found: $DATASET"; exit 1; }

NEO4J_DB="neo4j"
NEO4J_USER="${NEO4J_USER:-neo4j}"
NEO4J_PASS="${NEO4J_PASSWORD:-password}"



"$NEO4J_HOME/bin/neo4j" stop || true
sleep 5

rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB"
rm -rf "$NEO4J_HOME/data/transactions/${NEO4J_DB}"*


AUTH_FILE="$NEO4J_HOME/data/dbms/auth"
if [ ! -s "$AUTH_FILE" ]; then
    "$NEO4J_HOME/bin/neo4j-admin" set-initial-password "$NEO4J_PASS" || true
fi

"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="|" \
  --nodes=Comment="$DATASET/comment_0_0.csv" \
  --nodes=Forum="$DATASET/forum_0_0.csv" \
  --nodes=Person="$DATASET/person_0_0.csv" \
  --nodes=Post="$DATASET/post_0_0.csv" \
  --nodes=Place="$DATASET/place_0_0.csv" \
  --nodes=Organisation="$DATASET/organisation_0_0.csv" \
  --nodes=TagClass="$DATASET/tagclass_0_0.csv" \
  --nodes=Tag="$DATASET/tag_0_0.csv" \
  --relationships=HAS_CREATOR="$DATASET/comment_hasCreator_person_0_0.csv" \
  --relationships=HAS_TAG="$DATASET/comment_hasTag_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$DATASET/comment_isLocatedIn_place_0_0.csv" \
  --relationships=REPLY_OF="$DATASET/comment_replyOf_comment_0_0.csv" \
  --relationships=REPLY_OF="$DATASET/comment_replyOf_post_0_0.csv" \
  --relationships=CONTAINER_OF="$DATASET/forum_containerOf_post_0_0.csv" \
  --relationships=HAS_MEMBER="$DATASET/forum_hasMember_person_0_0.csv" \
  --relationships=HAS_MODERATOR="$DATASET/forum_hasModerator_person_0_0.csv" \
  --relationships=HAS_TAG="$DATASET/forum_hasTag_tag_0_0.csv" \
  --relationships=HAS_INTEREST="$DATASET/person_hasInterest_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$DATASET/person_isLocatedIn_place_0_0.csv" \
  --relationships=KNOWS="$DATASET/person_knows_person_0_0.csv" \
  --relationships=LIKES="$DATASET/person_likes_comment_0_0.csv" \
  --relationships=LIKES="$DATASET/person_likes_post_0_0.csv" \
  --relationships=STUDY_AT="$DATASET/person_studyAt_organisation_0_0.csv" \
  --relationships=WORK_AT="$DATASET/person_workAt_organisation_0_0.csv" \
  --relationships=HAS_CREATOR="$DATASET/post_hasCreator_person_0_0.csv" \
  --relationships=HAS_TAG="$DATASET/post_hasTag_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$DATASET/post_isLocatedIn_place_0_0.csv" \
  --relationships=IS_LOCATED_IN="$DATASET/organisation_isLocatedIn_place_0_0.csv" \
  --relationships=IS_PART_OF="$DATASET/place_isPartOf_place_0_0.csv" \
  --relationships=HAS_TYPE="$DATASET/tag_hasType_tagclass_0_0.csv" \
  --relationships=IS_SUBCLASS_OF="$DATASET/tagclass_isSubclassOf_tagclass_0_0.csv"


echo "IMPORT DONE"


echo "Starting Neo4j..."
"$NEO4J_HOME/bin/neo4j" start

echo "Waiting for Neo4j to be ready..."
for i in $(seq 1 30); do
  if curl -s http://localhost:7574 > /dev/null 2>&1; then
    echo "Neo4j is ready!"
    break
  fi
  echo "Still waiting... ($i/30)"
  sleep 2
done

"$NEO4J_HOME/bin/neo4j" status
echo "Neo4j browser available at: http://localhost:7574/browser/"
echo "Bolt connection: bolt://localhost:8687"

