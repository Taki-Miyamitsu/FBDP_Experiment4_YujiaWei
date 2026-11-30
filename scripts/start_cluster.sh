#!/usr/bin/env bash
# 启动本机 Spark Standalone 集群（1 Master + 1 Worker）与 History Server
set -euo pipefail
LAB_DIR="$(cd "$(dirname "$0")/.." && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/opt/spark-4.0.5-bin-hadoop3}"
export SPARK_MASTER_HOST=localhost SPARK_LOCAL_IP=127.0.0.1
mkdir -p "$LAB_DIR/spark-events"
"$SPARK_HOME/sbin/start-master.sh"
"$SPARK_HOME/sbin/start-worker.sh" spark://localhost:7077 --cores 4 --memory 6g
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$LAB_DIR/spark-events" \
  "$SPARK_HOME/sbin/start-history-server.sh"
echo "Master UI: http://localhost:8080   History UI: http://localhost:18080"
