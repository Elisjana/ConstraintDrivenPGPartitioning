#!/usr/bin/env bash
set -euo pipefail
set -x

ROOT_DIR="/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning"
PROJECT_DIR="$ROOT_DIR"
DATASETS_DIR="$PROJECT_DIR/datasets/LDBC"
ORIGINAL_DIR="$DATASETS_DIR/original"
TOOLS_DIR="/mnt/c/Tools"
NEO4J_TAR="/mnt/c/Tools/neo4j-community-4.4.12-unix.tar.gz"
NEO4J_VERSION="neo4j-community-4.4.12"
NEO4J_HOME="$TOOLS_DIR/$NEO4J_VERSION"
OUTPUT_BASE_DIR="$PROJECT_DIR/output"

NEO4J_PORT=7687
NEO4J_DB="neo4j"
NEO4J_USER="neo4j"
NEO4J_PASS="password"


#################################################### Ensuring prerequisites #########################################################
echo "[*] Ensuring prerequisites..."
if ! command -v java >/dev/null 2>&1; then
  sudo apt-get update -y
  sudo apt-get install -y openjdk-11-jre-headless
fi
if ! command -v lsof >/dev/null 2>&1; then
  sudo apt-get install -y lsof
fi
if ! command -v unzip >/dev/null 2>&1; then
  sudo apt-get install -y unzip
fi

#################################################### Extract Neo4j once ##############################################################
if [ ! -d "$NEO4J_HOME" ]; then
  [ -f "$NEO4J_TAR" ] || { echo "Neo4j tar not found: $NEO4J_TAR"; exit 1; }
  tar -xzvf "$NEO4J_TAR" -C "$TOOLS_DIR"
fi

#################################################### NEO4J Configurations #############################################################
CONF="$NEO4J_HOME/conf/neo4j.conf"
grep -q '^dbms.default_listen_address' "$CONF" || echo "dbms.default_listen_address=0.0.0.0" | tee -a "$CONF" >/dev/null
grep -q '^dbms.connector.bolt.listen_address' "$CONF" || echo "dbms.connector.bolt.listen_address=0.0.0.0:$NEO4J_PORT" | tee -a "$CONF" >/dev/null

#################################################### Stop NEO4J and free the port #####################################################
"$NEO4J_HOME/bin/neo4j" stop || true
if lsof -ti :"$NEO4J_PORT" >/dev/null 2>&1; then
    kill -9 "$(lsof -ti :"$NEO4J_PORT")" || true
fi

#################################################### Clean previous stores and runs ####################################################
rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB"*
rm -rf "$NEO4J_HOME/data/transactions/$NEO4J_DB"*
rm -rf "$NEO4J_HOME/logs/$NEO4J_DB"*

#################################################### Set initial password ##############################################################
AUTH_FILE="$NEO4J_HOME/data/dbms/auth"
if [ ! -s "$AUTH_FILE" ]; then
    "$NEO4J_HOME/bin/neo4j-admin" set-initial-password "$NEO4J_PASS" || true
fi

#################################################### Prepare dataset once ###############################################################
if [ -d "$ORIGINAL_DIR" ] && find "$ORIGINAL_DIR" -maxdepth 1 -type f -iname "*.csv" -print -quit | grep -q . ; then
    echo "Found CSVs in $ORIGINAL_DIR — using existing data."
else
    echo "Creating and populating $ORIGINAL_DIR from ZIP archives..."
    mkdir -p "$ORIGINAL_DIR"
    TMP_EXTRACT="$ORIGINAL_DIR/.tmp_extract"
    rm -rf "$TMP_EXTRACT"; mkdir -p "$TMP_EXTRACT"

    any_zip_found=false
    for z in "$DATASETS_DIR"/*.zip; do
        [ -e "$z" ] || continue
        any_zip_found=true
        unzip -q -o "$z" -d "$TMP_EXTRACT"
    done

    if [ "$any_zip_found" = false ]; then
        echo "ERROR: No .zip archives found in $DATASETS_DIR"; exit 1
    fi

    find "$TMP_EXTRACT" -type f -iname "*.csv" ! -iname "._*" -exec mv -f {} "$ORIGINAL_DIR"/ \;
    for d in "$DATASETS_DIR"/ldbc_inputs*; do
        [ -d "$d" ] || continue
        find "$d" -type f -iname "*.csv" -exec mv -f {} "$ORIGINAL_DIR"/ \;
    done
    rm -rf "$TMP_EXTRACT"

    find "$ORIGINAL_DIR" -maxdepth 1 -type f -iname "*.csv" -print -quit | grep -q . || {
        echo "ERROR: No CSV files ended up in $ORIGINAL_DIR"; exit 1; }
fi

#################################################### Sanity checks for required CSVs #########################################################
req=(comment_0_0.csv forum_0_0.csv person_0_0.csv post_0_0.csv place_0_0.csv organisation_0_0.csv tagclass_0_0.csv tag_0_0.csv \
     comment_hasCreator_person_0_0.csv comment_hasTag_tag_0_0.csv comment_isLocatedIn_place_0_0.csv \
     comment_replyOf_comment_0_0.csv comment_replyOf_post_0_0.csv \
     forum_containerOf_post_0_0.csv forum_hasMember_person_0_0.csv forum_hasModerator_person_0_0.csv forum_hasTag_tag_0_0.csv \
     person_hasInterest_tag_0_0.csv person_isLocatedIn_place_0_0.csv person_knows_person_0_0.csv \
     person_likes_comment_0_0.csv person_likes_post_0_0.csv person_studyAt_organisation_0_0.csv person_workAt_organisation_0_0.csv \
     post_hasCreator_person_0_0.csv post_hasTag_tag_0_0.csv post_isLocatedIn_place_0_0.csv \
     organisation_isLocatedIn_place_0_0.csv place_isPartOf_place_0_0.csv tag_hasType_tagclass_0_0.csv tagclass_isSubclassOf_tagclass_0_0.csv)

    for f in "${req[@]}"; do
      [ -f "$ORIGINAL_DIR/$f" ] || { echo "Missing CSV: $ORIGINAL_DIR/$f"; exit 1; }
    done


#################################################### Appropriate imports (server must be OFF) #################################################
"$NEO4J_HOME/bin/neo4j-admin" import \
  --database="$NEO4J_DB" \
  --force=true \
  --delimiter="|" \
  --nodes=Comment="$ORIGINAL_DIR/comment_0_0.csv" \
  --nodes=Forum="$ORIGINAL_DIR/forum_0_0.csv" \
  --nodes=Person="$ORIGINAL_DIR/person_0_0.csv" \
  --nodes=Post="$ORIGINAL_DIR/post_0_0.csv" \
  --nodes=Place="$ORIGINAL_DIR/place_0_0.csv" \
  --nodes=Organisation="$ORIGINAL_DIR/organisation_0_0.csv" \
  --nodes=TagClass="$ORIGINAL_DIR/tagclass_0_0.csv" \
  --nodes=Tag="$ORIGINAL_DIR/tag_0_0.csv" \
  --relationships=HAS_CREATOR="$ORIGINAL_DIR/comment_hasCreator_person_0_0.csv" \
  --relationships=HAS_TAG="$ORIGINAL_DIR/comment_hasTag_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$ORIGINAL_DIR/comment_isLocatedIn_place_0_0.csv" \
  --relationships=REPLY_OF="$ORIGINAL_DIR/comment_replyOf_comment_0_0.csv" \
  --relationships=REPLY_OF="$ORIGINAL_DIR/comment_replyOf_post_0_0.csv" \
  --relationships=CONTAINER_OF="$ORIGINAL_DIR/forum_containerOf_post_0_0.csv" \
  --relationships=HAS_MEMBER="$ORIGINAL_DIR/forum_hasMember_person_0_0.csv" \
  --relationships=HAS_MODERATOR="$ORIGINAL_DIR/forum_hasModerator_person_0_0.csv" \
  --relationships=HAS_TAG="$ORIGINAL_DIR/forum_hasTag_tag_0_0.csv" \
  --relationships=HAS_INTEREST="$ORIGINAL_DIR/person_hasInterest_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$ORIGINAL_DIR/person_isLocatedIn_place_0_0.csv" \
  --relationships=KNOWS="$ORIGINAL_DIR/person_knows_person_0_0.csv" \
  --relationships=LIKES="$ORIGINAL_DIR/person_likes_comment_0_0.csv" \
  --relationships=LIKES="$ORIGINAL_DIR/person_likes_post_0_0.csv" \
  --relationships=STUDIES_AT="$ORIGINAL_DIR/person_studyAt_organisation_0_0.csv" \
  --relationships=WORKS_AT="$ORIGINAL_DIR/person_workAt_organisation_0_0.csv" \
  --relationships=HAS_CREATOR="$ORIGINAL_DIR/post_hasCreator_person_0_0.csv" \
  --relationships=HAS_TAG="$ORIGINAL_DIR/post_hasTag_tag_0_0.csv" \
  --relationships=IS_LOCATED_IN="$ORIGINAL_DIR/post_isLocatedIn_place_0_0.csv" \
  --relationships=IS_LOCATED_IN="$ORIGINAL_DIR/organisation_isLocatedIn_place_0_0.csv" \
  --relationships=IS_PART_OF="$ORIGINAL_DIR/place_isPartOf_place_0_0.csv" \
  --relationships=HAS_TYPE="$ORIGINAL_DIR/tag_hasType_tagclass_0_0.csv" \
  --relationships=IS_SUBCLASS_OF="$ORIGINAL_DIR/tagclass_isSubclassOf_tagclass_0_0.csv" 

#################################################### Start NEO4J ###############################################################
  echo "Starting Neo4j..."
  "$NEO4J_HOME/bin/neo4j" start

#################################################### Wait for Neo4j to start #############################################################
  echo "Waiting for Neo4j to start..."
  sleep 100  

#################################################### Console prints #############################################################
  echo "Neo4j is up on bolt://localhost:$NEO4J_PORT (db=$NEO4J_DB)"
  echo "Login: $NEO4J_USER / $NEO4J_PASS"
  echo "Import completed successfully" > "$OUTPUT_BASE_DIR/import_log.txt"


#################################################### Stop NEO4J ###############################################################
  echo "Stopping Neo4j..."
  "$NEO4J_DIR/bin/neo4j" stop
  sleep 100  


#################################################### Dynamically kill any process on port 7687 ##################################
    echo "Checking and killing any process on port $NEO4J_PORT..."
    PID=$(lsof -t -i :$NEO4J_PORT)

    if [ -z "$PID" ]; then
        echo "No process found on port $NEO4J_PORT."
    else
        echo "Killing process with PID: $PID"
        kill -9 $PID
        if [ $? -eq 0 ]; then
            echo "Process $PID successfully killed."
        else
            echo "Failed to kill process $PID."
        fi
    fi

    echo "Finished processing dataset: $dataset"
    echo ""