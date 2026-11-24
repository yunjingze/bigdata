#!/bin/bash
# 实验四 非并行版：单机运行 Apriori
# 用法: ./run_seq.sh [数据文件] [min_support]
set -eo pipefail
cd "$(dirname "$0")"

export PYTHONIOENCODING=utf-8
DATA=${1:-../data/transactions.txt}
MIN_SUPPORT=${2:-0.01}
OUT=../results/result_seq.txt

mkdir -p ../results
echo ">>> 数据: $DATA   min_support=$MIN_SUPPORT"
START=$(date +%s.%N)
python3 apriori_seq.py --input "$DATA" --min-support "$MIN_SUPPORT" --out "$OUT"
END=$(date +%s.%N)
ELAPSED=$(echo "$END $START" | awk '{printf "%.2f", $1-$2}')
echo ">>> 非并行版总耗时(含读数据): ${ELAPSED} s"
echo -e "seq\t$MIN_SUPPORT\t$ELAPSED" >> ../results/timing.tsv
