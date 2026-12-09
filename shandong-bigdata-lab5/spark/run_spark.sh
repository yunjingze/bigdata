#!/usr/bin/env bash
# 提交 Spark 作业；YARN 资源不够时自动回退到 local[*]。
# 用法: ./run_spark.sh [输入HDFS路径] [本地输出目录] [master]
set -e

IN=${1:-/lab5/input/access.log}
OUT=${2:-out/spark}
MASTER=${3:-yarn}
HERE=$(cd "$(dirname "$0")" && pwd)
cd "${HERE}/.."

hdfs dfs -test -e "${IN}" || { echo "HDFS 上没有 ${IN}，请先跑 ../hadoop/run_hadoop.sh 或手动 put"; exit 1; }
rm -rf "${OUT}"
mkdir -p "${OUT}"

submit () {
  local m=$1
  echo "==> spark-submit --master ${m} --output ${OUT}"
  spark-submit \
    --master "${m}" \
    --deploy-mode client \
    --num-executors 2 \
    --executor-cores 2 \
    --executor-memory 1g \
    --driver-memory 1g \
    "${HERE}/log_analysis.py" \
    --input "${IN}" --output "${OUT}" --topn 10 --master "${m}"
}

if [ "${MASTER}" = "yarn" ]; then
  submit yarn || { echo "!! YARN 提交失败，回退 local[*]"; submit "local[*]"; }
else
  submit "${MASTER}"
fi

echo "完成，结果在 ${OUT}/"
ls -l "${OUT}"
