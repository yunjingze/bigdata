#!/bin/bash
# 实验四 一键跑完整流程：生成数据 -> 上传 HDFS -> 非并行 -> 并行 -> 一致性校验 -> 汇总
set -eo pipefail
cd "$(dirname "$0")"

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/usr/local/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export SPARK_HOME=/usr/local/spark
export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH

TRANS=${1:-500000}
MIN_SUPPORT=${2:-0.01}

mkdir -p results logs
rm -f results/timing.tsv

echo "========== 第 1 步：生成数据集（${TRANS} 条交易） =========="
if [ ! -f data/transactions.txt ] || [ "$TRANS" != "500000" ]; then
    python3 data/gen_data.py --trans "$TRANS" --out data/transactions.txt
fi
wc -l data/transactions.txt
ls -lh data/transactions.txt

echo "========== 第 2 步：运行非并行版 =========="
(cd sequential && ./run_seq.sh ../data/transactions.txt "$MIN_SUPPORT") 2>&1 | tee logs/seq.log

echo "========== 第 3 步：运行并行版（Spark on YARN） =========="
(cd spark && ./run_spark.sh "$MIN_SUPPORT") 2>&1 | tee logs/spark.log

echo "========== 第 4 步：一致性校验 =========="
python3 compare/compare_results.py results/result_seq.txt results/result_spark.txt 2>&1 | tee logs/compare.log

echo "========== 第 5 步：汇总 =========="
{
    echo "数据规模(交易条数)	min_support	非并行耗时(s)	并行耗时(s)	加速比"
    python3 - "$TRANS" "$MIN_SUPPORT" <<'PY'
import sys
trans, ms = sys.argv[1], sys.argv[2]
t = {}
for line in open("results/timing.tsv", encoding="utf-8"):
    name, s, sec = line.strip().split("\t")
    t[name] = float(sec)
seq = t.get("seq", 0.0)
sp = t.get("spark_yarn") or t.get("spark_local") or 0.0
ratio = ("%.2f" % (seq / sp)) if sp else "-"
print("%s\t%s\t%.2f\t%.2f\t%s" % (trans, ms, seq, sp, ratio))
PY
} | tee results/summary.txt

echo ">>> 全部完成。结果文件: results/result_seq.txt, results/result_spark.txt, results/summary.txt"
