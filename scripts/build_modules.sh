#!/bin/bash
set -euo pipefail
cd "$PROJECT_ROOT"

"$SBT" -java-home "$JAVA11_HOME" dataparserModule/assembly annotationModule/assembly partitioningModule/assembly
"$SBT" -java-home "$JAVA8_HOME" shinerModule/assembly

SHINER_JAR=shinerModule/target/scala-2.11/shinerModule-assembly-0.1.0-SNAPSHOT.jar
ENGINE_JAR=external-jars/gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar

for node in $CLUSTER_NODES; do
  ssh -o BatchMode=yes "$SSH_USER@$node" "mkdir -p $(dirname "$SHINER_JAR_ON_NODES") $PROJECT_ROOT/external-jars"
  scp -q "$SHINER_JAR" "$SSH_USER@$node:$SHINER_JAR_ON_NODES"
  if ! ssh -o BatchMode=yes "$SSH_USER@$node" "test -f $PROJECT_ROOT/$ENGINE_JAR"; then
    scp -q "$ENGINE_JAR" "$SSH_USER@$node:$PROJECT_ROOT/$ENGINE_JAR"
  fi
done
