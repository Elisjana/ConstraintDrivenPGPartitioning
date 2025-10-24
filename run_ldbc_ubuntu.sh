    #!/bin/bash
    set -euo pipefail
    set -x  # show each command as it runs

    ROOT_DIR="/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning"
    PROJECT_DIR="$ROOT_DIR"
    DATASETS_DIR="$PROJECT_DIR/datasets/LDBC"
    ORIGINAL_DIR="$DATASETS_DIR/original"
    TOOLS_DIR="/mnt/c/Tools"
    GRAPH_PARTITIONING_DIR="$PROJECT_DIR/pgpartitioner"

    NEO4J_TAR="/mnt/c/Tools/neo4j-community-4.4.12-unix.tar.gz"
    NEO4J_VERSION="neo4j-community-4.4.12"
    NEO4J_HOME="$TOOLS_DIR/$NEO4J_VERSION"   
    OUTPUT_BASE_DIR="$PROJECT_DIR/output"

    NEO4J_PORT=7687
    NEO4J_DB="neo4j"
    NEO4J_USER="neo4j"
    NEO4J_PASS="password"


    # --- PRECHECKS (install once if needed) --- Ensure unzip exists
    if ! command -v java >/dev/null 2>&1; then
        sudo apt-get update -y
        sudo apt-get install -y openjdk-11-jre-headless
    fi
        if ! command -v lsof >/dev/null 2>&1; then
            sudo apt-get install -y lsof
    fi


    # if original exists and already contains csvs, keep it
    if [ -d "$ORIGINAL_DIR" ] && find "$ORIGINAL_DIR" -maxdepth 1 -type f -iname "*.csv" -print -quit | grep -q . ; then
        echo "Found CSVs in $ORIGINAL_DIR — using existing data."

    else
        echo "Creating and populating $ORIGINAL_DIR from ZIP archives..."
        TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
        RUN_OUTPUT_DIR="$OUTPUT_BASE_DIR/run_$TIMESTAMP"

        mkdir -p "$OUTPUT_BASE_DIR"
        cd "$ROOT_DIR"
        echo "Output for this run will be stored in: $RUN_OUTPUT_DIR"


        # Extract all .zip files found directly under DATASETS_DIR
        TMP_EXTRACT="$ORIGINAL_DIR/.tmp_extract"
        rm -rf "$TMP_EXTRACT"
        mkdir -p "$TMP_EXTRACT"

        any_zip_found=false
        for z in "$DATASETS_DIR"/*.zip; do
            [ -e "$z" ] || continue
            any_zip_found=true
            echo " - Extracting: $(basename "$z")"
            unzip -q -o "$z" -d "$TMP_EXTRACT"
        done

        if [ "$any_zip_found" = false ]; then
            echo "ERROR: No .zip archives found in $DATASETS_DIR"
            echo "Place your ldbc_inputs*.zip files there and re-run."
            exit 1
        fi

        # move all CSVs (from any nested structure) into original/
        echo " - Collecting CSVs into $ORIGINAL_DIR"
        find "$TMP_EXTRACT" -type f -iname "*.csv" ! -iname "._*" -exec mv -f {} "$ORIGINAL_DIR"/ \;


        # optional: also sweep already-extracted ldbc_inputs* folders if they exist
        for d in "$DATASETS_DIR"/ldbc_inputs*; do
            [ -d "$d" ] || continue
            find "$d" -type f -iname "*.csv" -exec mv -f {} "$ORIGINAL_DIR"/ \;
        done

        # clean temp
        rm -rf "$TMP_EXTRACT"

        # sanity check
        if ! find "$ORIGINAL_DIR" -maxdepth 1 -type f -iname "*.csv" -print -quit | grep -q . ; then
            echo "ERROR: No CSV files ended up in $ORIGINAL_DIR"
            exit 1
        fi

        echo "CSVs ready in: $ORIGINAL_DIR"
        fi

        echo "Using dataset directory: $ORIGINAL_DIR"
        datasets=("$ORIGINAL_DIR")


    # --- Extract Neo4j once (idempotent) ---
    if [ ! -d "$NEO4J_HOME" ]; then
        if [ -f "$NEO4J_TAR" ]; then
            echo "Extracting Neo4j from $NEO4J_TAR..."
            tar -xzvf "$NEO4J_TAR" -C "$TOOLS_DIR"
        else
            echo "Neo4j archive not found at $NEO4J_TAR"
            exit 1
        fi
    else
        echo "Neo4j already extracted at $NEO4J_HOME"
    fi



    # Small config touch-ups (idempotent)
    CONF="$NEO4J_HOME/conf/neo4j.conf"
    grep -q '^dbms.default_listen_address' "$CONF" || echo "dbms.default_listen_address=0.0.0.0" | tee -a "$CONF" >/dev/null
    grep -q '^dbms.connector.bolt.listen_address' "$CONF" || echo "dbms.connector.bolt.listen_address=0.0.0.0:$NEO4J_PORT" | tee -a "$CONF" >/dev/null

   

    # --- Set initial password only if not already set ---
    AUTH_FILE="$NEO4J_HOME/data/dbms/auth"
    if [ ! -s "$AUTH_FILE" ]; then
        echo "Setting initial Neo4j password..."
        "$NEO4J_HOME/bin/neo4j-admin" set-initial-password "$NEO4J_PASS" || true
    else
        echo "Neo4j password already set — skipping initial password setup."
    fi



    # --- Stop Neo4j if running and free the port ---
    if "$NEO4J_HOME/bin/neo4j" status || true; then
        "$NEO4J_HOME/bin/neo4j" stop || true
    fi
        if lsof -ti :"$NEO4J_PORT" >/dev/null 2>&1; then
        kill -9 "$(lsof -ti :"$NEO4J_PORT")" || true
    fi
    # --- Clean destination DB dir before import (offline import) ---
    rm -rf "$NEO4J_HOME/data/databases/$NEO4J_DB" "$NEO4J_HOME/data/transactions/$NEO4J_DB"



    # Loop through each dataset directory we found
    for current_dataset_dir in "${datasets[@]}"; do
        echo "==============================="
        echo "Processing Dataset dir: $current_dataset_dir"
        echo "==============================="


        # Import the CSV files into Neo4j
        echo "Importing data into Neo4j..."
        "$NEO4J_HOME/bin/neo4j-admin" import \
            --database="$NEO4J_DB" \
            --force=true \
            --delimiter="|" \
            --nodes=Comment="$current_dataset_dir/comment_0_0.csv" \
            --nodes=Forum="$current_dataset_dir/forum_0_0.csv" \
            --nodes=Person="$current_dataset_dir/person_0_0.csv" \
            --nodes=Post="$current_dataset_dir/post_0_0.csv" \
            --nodes=Place="$current_dataset_dir/place_0_0.csv" \
            --nodes=Organisation="$current_dataset_dir/organisation_0_0.csv" \
            --nodes=TagClass="$current_dataset_dir/tagclass_0_0.csv" \
            --nodes=Tag="$current_dataset_dir/tag_0_0.csv" \
            --relationships=HAS_CREATOR="$current_dataset_dir/comment_hasCreator_person_0_0.csv" \
            --relationships=HAS_TAG="$current_dataset_dir/comment_hasTag_tag_0_0.csv" \
            --relationships=IS_LOCATED_IN="$current_dataset_dir/comment_isLocatedIn_place_0_0.csv" \
            --relationships=REPLY_OF="$current_dataset_dir/comment_replyOf_comment_0_0.csv" \
            --relationships=REPLY_OF="$current_dataset_dir/comment_replyOf_post_0_0.csv" \
            --relationships=CONTAINER_OF="$current_dataset_dir/forum_containerOf_post_0_0.csv" \
            --relationships=HAS_MEMBER="$current_dataset_dir/forum_hasMember_person_0_0.csv" \
            --relationships=HAS_MODERATOR="$current_dataset_dir/forum_hasModerator_person_0_0.csv" \
            --relationships=HAS_TAG="$current_dataset_dir/forum_hasTag_tag_0_0.csv" \
            --relationships=HAS_INTEREST="$current_dataset_dir/person_hasInterest_tag_0_0.csv" \
            --relationships=IS_LOCATED_IN="$current_dataset_dir/person_isLocatedIn_place_0_0.csv" \
            --relationships=KNOWS="$current_dataset_dir/person_knows_person_0_0.csv" \
            --relationships=LIKES="$current_dataset_dir/person_likes_comment_0_0.csv" \
            --relationships=LIKES="$current_dataset_dir/person_likes_post_0_0.csv" \
            --relationships=STUDIES_AT="$current_dataset_dir/person_studyAt_organisation_0_0.csv" \
            --relationships=WORKS_AT="$current_dataset_dir/person_workAt_organisation_0_0.csv" \
            --relationships=HAS_CREATOR="$current_dataset_dir/post_hasCreator_person_0_0.csv" \
            --relationships=HAS_TAG="$current_dataset_dir/post_hasTag_tag_0_0.csv" \
            --relationships=IS_LOCATED_IN="$current_dataset_dir/post_isLocatedIn_place_0_0.csv" \
            --relationships=IS_LOCATED_IN="$current_dataset_dir/organisation_isLocatedIn_place_0_0.csv" \
            --relationships=IS_PART_OF="$current_dataset_dir/place_isPartOf_place_0_0.csv" \
            --relationships=HAS_TYPE="$current_dataset_dir/tag_hasType_tagclass_0_0.csv" \
            --relationships=IS_SUBCLASS_OF="$current_dataset_dir/tagclass_isSubclassOf_tagclass_0_0.csv"
    done
   

    # --- Start Neo4j once ---
    "$NEO4J_HOME/bin/neo4j" start

    # Wait a bit for Bolt to bind
    for i in {1..20}; do
        if lsof -ti :"$NEO4J_PORT" >/dev/null 2>&1; then break; fi
        sleep 2
    done

    # --- Stop Neo4j once is created---
    #"$NEO4J_HOME/bin/neo4j" stop


    echo "Neo4j is up on bolt://localhost:$NEO4J_PORT with database '$NEO4J_DB'"
    echo "Login: $NEO4J_USER / $NEO4J_PASS"
    echo "Import completed successfully" > "$OUTPUT_BASE_DIR/import_log.txt"