#!/bin/bash
set -euo pipefail

PROJECT_ROOT="$HOME/ConstraintDrivenPGPartitioning"
JAVA_8_HOME="/usr/lib/jvm/java-8-openjdk-amd64"
JAVA_8_BIN="$JAVA_8_HOME/bin/java"

cd "$PROJECT_ROOT"

# Force Java 8 for everything in this script
export JAVA_HOME="$JAVA_8_HOME"
export PATH="$JAVA_8_HOME/bin:$PATH"

echo "===> Using Java 8"
java -version

echo "===> Compiling shinerModule"
sbt "project shinerModule" compile

echo "===> Exporting runtime classpath"
CLASSES="shinerModule/target/scala-2.11/classes"
EXT_JARS="external-jars/*"
SBT_CP=$(sbt "project shinerModule" "export runtime:fullClasspath" | tail -n 1)

echo "===> Running shinerModule.Main"
exec "$JAVA_8_BIN" -Xmx8G -cp "$CLASSES:$EXT_JARS:$SBT_CP" \
  -Dspark.master=local[*] \
  -Dspark.ui.enabled=false \
  -Dspark.ui.showConsoleProgress=false \
  -Dspark.sql.ui.retainedExecutions=0 \
  -Dspark.executorEnv.JAVA_HOME="$JAVA_8_HOME" \
  -Dspark.driver.extraJavaOptions="-Djava.home=$JAVA_8_HOME" \
  -Dspark.executor.extraJavaOptions="-Djava.home=$JAVA_8_HOME" \
  shinerModule.Main