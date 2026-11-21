#!/usr/bin/env bash
set -euo pipefail

spark_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
name=$1
script=$2
shift 2

exec spark-submit \
  --master "${SPARK_MASTER:-spark://spark-master:7077}" \
  --name "$name" \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  --py-files "$spark_dir/spark_common.py" \
  "$script" "$@"
