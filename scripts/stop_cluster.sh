#!/usr/bin/env bash
SPARK_HOME="${SPARK_HOME:-$HOME/opt/spark-4.0.5-bin-hadoop3}"
"$SPARK_HOME/sbin/stop-history-server.sh"; "$SPARK_HOME/sbin/stop-worker.sh"; "$SPARK_HOME/sbin/stop-master.sh"
