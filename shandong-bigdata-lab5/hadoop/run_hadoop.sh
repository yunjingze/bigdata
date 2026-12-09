#!/usr/bin/env bash
# 一键跑 Hadoop Streaming 的 7 个统计作业。
# 用法: ./run_hadoop.sh [输入文件] [HDFS目录]
set -e

IN=${1:-data/access.log}
HDFS_IN=${2:-/lab5/input}
HDFS_OUT=${3:-/lab5/output}
STREAM_JAR=$(ls "${HADOOP_HOME}"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -1)
HERE=$(cd "$(dirname "$0")" && pwd)

echo "==> 上传日志到 HDFS: ${HDFS_IN}"
hdfs dfs -mkdir -p "${HDFS_IN}"
hdfs dfs -put -f "${IN}" "${HDFS_IN}/access.log"
hdfs dfs -ls "${HDFS_IN}"

# traffic 的 key 是 "D\t2026-12-01"（两个字段），其余作业 key 只有一个字段。
# 这个参数一旦设错，Reducer 拿到的 value 会是空串，int("") 直接抛异常 → reduce 任务失败。
key_fields () {
  case "$1" in
    traffic) echo 2 ;;
    *)       echo 1 ;;
  esac
}

run_job () {
  local job=$1
  local kf=$(key_fields "${job}")
  echo "==> 作业 ${job}（key 字段数=${kf}）"
  hdfs dfs -rm -r -f "${HDFS_OUT}/${job}" >/dev/null 2>&1 || true
  hadoop jar "${STREAM_JAR}" \
    -D mapreduce.job.name="lab5-${job}" \
    -D mapreduce.job.reduces=2 \
    -D stream.num.map.output.key.fields="${kf}" \
    -files "${HERE}/mapper.py,${HERE}/reducer.py" \
    -mapper "python3 mapper.py ${job}" \
    -reducer "python3 reducer.py ${job}" \
    -input "${HDFS_IN}/access.log" \
    -output "${HDFS_OUT}/${job}"
}

for job in traffic url status os browser ip session; do
  run_job "${job}"
done

echo "==> 取回结果"
mkdir -p "${HERE}/../out/hadoop"
for job in traffic url status os browser ip session; do
  hdfs dfs -getmerge "${HDFS_OUT}/${job}" "${HERE}/../out/hadoop/${job}.tsv"
  echo "  ${job}.tsv  $(wc -l < "${HERE}/../out/hadoop/${job}.tsv") 行"
done
echo "完成，结果在 out/hadoop/"
