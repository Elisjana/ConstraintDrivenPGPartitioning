#!/bin/bash
set -euo pipefail
cd "$PROJECT_ROOT"

if [ $# -ne 3 ]; then
  echo "usage: run_dataparser.sh <DATASET> <CONSTRAINTS_ROOT> <JSON_OUTPUT_ROOT>"
  exit 1
fi

DATASET=$1
CONSTRAINTS_ROOT=$2
JSON_OUTPUT_ROOT=$3

"$JAVA11_HOME/bin/java" \
  -DactiveDataset="$DATASET" \
  -DprojectRoot="$PROJECT_ROOT" \
  -DconstraintSerializer.inputRoot="$CONSTRAINTS_ROOT" \
  -DconstraintSerializer.outputRoot="$JSON_OUTPUT_ROOT" \
  -Duser.dir="$PROJECT_ROOT/dataparserModule" \
  -cp "$PROJECT_ROOT/dataparserModule/target/scala-2.12/dataparserModule-assembly-0.1.0-SNAPSHOT.jar" \
  dataparserModule.Main
