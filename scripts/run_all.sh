#!/usr/bin/env bash
# 在 Spark Standalone 集群上依次提交 3 个任务，并开启 event log 供 History Server 查看
set -euo pipefail
LAB_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SPARK_HOME="${SPARK_HOME:-$HOME/opt/spark-4.0.5-bin-hadoop3}"
# 两个 CSV 所在目录；转成绝对路径，因为 file:// 后面不能接相对路径
DATA_DIR="$(cd "${DATA_DIR:-$LAB_DIR/..}" && pwd)"
MASTER="${MASTER:-spark://localhost:7077}"
JAR="$LAB_DIR/target/lab4.jar"
WORK="$LAB_DIR/work"
EVENTS="$LAB_DIR/spark-events"
for f in "$DATA_DIR/customer_profile.csv" "$DATA_DIR/customer_finance.csv" "$JAR"; do
  [[ -f "$f" ]] || { echo "找不到文件：$f" >&2; exit 1; }
done
mkdir -p "$EVENTS" "$LAB_DIR/output"
rm -rf "$WORK"

PROFILE="file://$DATA_DIR/customer_profile.csv"
FINANCE="file://$DATA_DIR/customer_finance.csv"

submit() {
  local cls=$1; shift
  "$SPARK_HOME/bin/spark-submit" --master "$MASTER" --deploy-mode client \
    --class "$cls" \
    --driver-memory 2g --executor-memory 2g --total-executor-cores 4 \
    --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$EVENTS" \
    --conf spark.sql.shuffle.partitions=8 \
    "$JAR" "$PROFILE" "$FINANCE" "file://$WORK" "$@"
}

submit lab4.Task1RDD
submit lab4.Task2SQL
submit lab4.Task3ML

# 把结果整理到 output/：保留 Spark 输出目录结构（part-00000 + _SUCCESS），去掉 .crc 校验文件
for d in "$WORK"/*; do
  name=$(basename "$d")
  rm -rf "$LAB_DIR/output/$name"
  mkdir -p "$LAB_DIR/output/$name"
  cp "$d"/part-* "$d"/_SUCCESS "$LAB_DIR/output/$name/"
done
echo "done -> $LAB_DIR/output"
