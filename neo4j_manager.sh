#!/usr/bin/env bash
set -euo pipefail
set -x

NEO4J_HOME="$HOME/neo4j-community-4.4.12"

NEO4J_PORT=8687 
NEO4J_HTTP_PORT=7574 
NEO4J_DB="neo4j"
NEO4J_USER="neo4j"
NEO4J_PASS="password"

MODE="${1:-start}"

case "$MODE" in
  start)clear
    echo "Starting Neo4j..."
    "$NEO4J_HOME/bin/neo4j" start

    echo "Waiting for Neo4j to listen on port $NEO4J_PORT..."
    for i in {1..30}; do
      if ss -ntlp 2>/dev/null | grep -q ":$NEO4J_PORT"; then
        echo "Neo4j is up on bolt://localhost:$NEO4J_PORT (db=$NEO4J_DB)"
        echo "Login: $NEO4J_USER / $NEO4J_PASS"
        echo "Browser: http://localhost:$NEO4J_HTTP_PORT/browser/"
        exit 0
      fi
      sleep 2
    done

    echo "Neo4j did not start listening on port $NEO4J_PORT in time."
    exit 1
    ;;

  stop)
    echo "Stopping Neo4j..."
    "$NEO4J_HOME/bin/neo4j" stop || true
    ;;

  restart)
    echo "Restarting Neo4j..."
    "$NEO4J_HOME/bin/neo4j" stop || true
    sleep 3
    "$NEO4J_HOME/bin/neo4j" start

    echo "Waiting for Neo4j to listen on port $NEO4J_PORT..."
    for i in {1..30}; do
      if ss -ntlp 2>/dev/null | grep -q ":$NEO4J_PORT"; then
        echo "Neo4j is up on bolt://localhost:$NEO4J_PORT (db=$NEO4J_DB)"
        echo "Login: $NEO4J_USER / $NEO4J_PASS"
        echo "Browser: http://localhost:$NEO4J_HTTP_PORT/browser/"
        exit 0
      fi
      sleep 2
    done

    echo "Neo4j did not restart properly."
    exit 1
    ;;

  *)
    echo "Usage: $0 {start|stop|restart}"
    exit 1
    ;;
esac