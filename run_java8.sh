#!/usr/bin/env bash
set -e

export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH
hash -r

echo "JAVA_HOME=$JAVA_HOME"
java -version
which java
readlink -f $(which java)

sbt -java-home "$JAVA_HOME" "$@"