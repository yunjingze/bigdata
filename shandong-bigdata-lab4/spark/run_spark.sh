#!/bin/bash
# 实验四 并行版：spark-submit 提交到伪分布式 YARN（失败自动回退 local[*]）
set -eo pipefail
cd "$(dirname "$0")"

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/usr/local/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export SPARK_HOME=/usr/local/spark
export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3

MIN_SUPPORT=${1:-0.01}
IN=hdfs://localhost:9000/lab4/input
OUT=hdfs://localhost:9000/lab4/output

echo ">>> 确保数据集已上传到 HDFS /lab4/input"
hdfs dfs -mkdir -p /lab4/input
hdfs dfs -put -f ../data/transactions.txt /lab4/input/
hdfs dfs -rm -r -f /lab4/output >/dev/null 2>&1 || true

mkdir -p ../results
START=$(date +%s.%N)
if spark-submit --master yarn --deploy-mode client \
    --conf spark.executorEnv.PYSPARK_PYTHON=python3 \
    --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=python3 \
    apriori_spark.py "$IN" "$OUT" "$MIN_SUPPORT" 2>&1 | tee ../results/spark_run.log; then
    MODE=yarn
else
    echo ">>> yarn 模式失败，回退 local[*] 模式 ..."
    hdfs dfs -rm -r -f /lab4/output >/dev/null 2>&1 || true
    spark-submit --master "local[*]" apriori_spark.py "$IN" "$OUT" "$MIN_SUPPORT" 2>&1 | tee ../results/spark_run_local.log
    MODE=local
fi
END=$(date +%s.%N)
ELAPSED=$(echo "$END $START" | awk '{printf "%.2f", $1-$2}')

echo ">>> 从 HDFS 取回结果"
hdfs dfs -get -f /lab4/output/part-* ../results/result_spark.txt
echo ">>> 并行版总耗时(含提交与调度): ${ELAPSED} s （$MODE 模式）"
echo -e "spark_$MODE\t$MIN_SUPPORT\t$ELAPSED" >> ../results/timing.tsv
