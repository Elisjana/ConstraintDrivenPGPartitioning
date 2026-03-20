#!/usr/bin/env bash
set -euo pipefail
set -x

NEO4J_HOME="$HOME/neo4j-community-4.4.12"

NEO4J_PORT=7687
NEO4J_DB="neo4j"
NEO4J_USER="neo4j"
NEO4J_PASS="password"

# Mode: start | stop | restart (default: start)
MODE="${1:-start}"

case "$MODE" in
  start)
    echo "Starting Neo4j..."
    "$NEO4J_HOME/bin/neo4j" start

    echo "Waiting for Neo4j to listen on port $NEO4J_PORT..."
    for i in {1..30}; do
      if ss -ntlp 2>/dev/null | grep -q ":$NEO4J_PORT"; then
        break
      fi
      sleep 2
    done

    #echo "Neo4j is up on bolt://localhost:$NEO4J_PORT (db=$NEO4J_DB)"
    #echo "Login: $NEO4J_USER / $NEO4J_PASS"
    #echo "Now open: http://localhost:7474/browser/"

    HOST_IP=$(hostname -I | awk '{print $1}')
    echo "Neo4j is up on bolt://$HOST_IP:$NEO4J_PORT (db=$NEO4J_DB)"
    echo "Login: $NEO4J_USER / $NEO4J_PASS"
    echo "Browser: http://$HOST_IP:$NEO4J_HTTP_PORT/browser/"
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
    ;;

  *)
    echo "Usage: $0 {start|stop|restart}"
    exit 1
    ;;
esac