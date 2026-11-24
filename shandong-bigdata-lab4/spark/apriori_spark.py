# -*- coding: utf-8 -*-
"""
实验四 并行化实现：PySpark 上的 Apriori 频繁项集挖掘

并行化设计（与单机版算法完全相同，只是把"计数"这一步分布到多个 Executor）：
  1) 交易数据从 HDFS 读入 RDD 并 cache 到内存，各层迭代共享，避免重复读盘；
  2) 每一层 k 的候选集在 Driver 端由 F(k-1) 前缀连接 + 剪枝生成，数量很小，
     用 broadcast 变量广播到所有 Executor，避免随任务重复传输；
  3) 计数阶段是真并行的部分：每个分区对自己的交易分片枚举 k 元组合，
     命中候选集就在分区内局部累加（相当于 Map 端的 Combiner），
     再经 reduceByKey 全局求和得到每个候选的全局支持度；
  4) 过滤掉支持度不足的候选得到 F(k)，Driver 收集频繁项集继续下一层；
     某一层为空则停止。
  —— 由于"候选集定义"和"阈值取整"与单机版完全一致，两侧结果必然逐行相同。

用法：
    spark-submit --master yarn apriori_spark.py \
        hdfs://localhost:9000/lab4/input hdfs://localhost:9000/lab4/output 0.01
"""
import math
import sys
import time
from collections import Counter
from itertools import combinations
from operator import add

from pyspark import SparkConf, SparkContext


def parse_line(line):
    """一行交易 -> 去重且排序后的商品元组"""
    line = line.strip()
    if not line:
        return ()
    return tuple(sorted(set(x.strip() for x in line.split(",") if x.strip())))


def gen_candidates(prev_itemsets, k):
    """由频繁 (k-1)-项集生成候选 k-项集：前缀连接 + Apriori 剪枝（与单机版同一函数）"""
    prev_itemsets = sorted(prev_itemsets)
    cands = set()
    for i in range(len(prev_itemsets)):
        a = prev_itemsets[i]
        for j in range(i + 1, len(prev_itemsets)):
            b = prev_itemsets[j]
            if a[:-1] < b[:-1]:
                continue
            if a[:-1] > b[:-1]:
                break
            cand = a + (b[-1],)
            if all(tuple(x for t, x in enumerate(cand) if t != m) in prev_itemsets
                   for m in range(k)):
                cands.add(cand)
    return cands


def count_partition(iterator, k, relevant, cands):
    """对一个分区的交易做局部计数（Map 端聚合），返回 (候选, 局部计数) 迭代器"""
    cnt = Counter()
    for t in iterator:
        if len(t) < k:
            continue
        items = [x for x in t if x in relevant]
        if len(items) < k:
            continue
        for cand in combinations(items, k):
            if cand in cands:
                cnt[cand] += 1
    return iter(cnt.items())


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    input_path = sys.argv[1]
    output_path = sys.argv[2] if len(sys.argv) > 2 else "hdfs://localhost:9000/lab4/output"
    min_support = float(sys.argv[3]) if len(sys.argv) > 3 else 0.01
    max_k = 6

    t_all = time.time()
    conf = SparkConf().setAppName("AprioriSpark")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    # 读入并缓存：后续每一层都复用这份 RDD
    rdd = (sc.textFile(input_path)
           .map(parse_line)
           .filter(lambda t: len(t) > 0)
           .cache())

    n = rdd.count()
    min_count = int(math.ceil(min_support * n))   # 与单机版相同的取整规则
    print("交易条数 N = %d，min_support = %.4f -> min_count = %d" % (n, min_support, min_count))

    freq = {}

    # ---------- k = 1：并行计数 ----------
    t_level = time.time()
    counts1 = (rdd.flatMap(lambda t: t)
               .map(lambda item: (item, 1))
               .reduceByKey(add)
               .collect())
    f1 = {tuple([item]): c for item, c in counts1 if c >= min_count}
    freq[1] = f1
    print("k=1  候选 %6d 个 -> 频繁 %6d 个  (%.2f s)" % (len(counts1), len(f1), time.time() - t_level))

    # ---------- k >= 2：广播候选集 + 分布式计数 ----------
    k = 2
    while k <= max_k and freq.get(k - 1):
        t_level = time.time()
        prev = set(freq[k - 1])
        cands = gen_candidates(prev, k)
        if not cands:
            break
        relevant = set(item for itemset in prev for item in itemset)   # 交易缩减
        bc_cands = sc.broadcast(frozenset(cands))
        bc_rel = sc.broadcast(frozenset(relevant))

        # mapPartitions: 分区内先做局部聚合，再 reduceByKey 全局求和
        counts = (rdd.mapPartitions(
                        lambda it: count_partition(it, k, bc_rel.value, bc_cands.value))
                  .reduceByKey(add)
                  .collect())
        fk = {c: v for c, v in counts if v >= min_count}
        print("k=%d  候选 %6d 个 -> 频繁 %6d 个  (%.2f s)" %
              (k, len(cands), len(fk), time.time() - t_level))
        bc_cands.unpersist()
        bc_rel.unpersist()
        if not fk:
            break
        freq[k] = fk
        k += 1

    # ---------- 与单机版完全相同的规范化输出 ----------
    lines = []
    for kk in sorted(freq):
        for itemset in sorted(freq[kk]):
            lines.append("%d\t%s\t%d\t%.6f" % (kk, ",".join(itemset), freq[kk][itemset],
                                              freq[kk][itemset] / float(n)))
    header = [
        "# 实验四 Apriori 频繁项集 —— 并行版（Spark）",
        "# 格式: 项集大小\t项集(逗号分隔)\t支持度计数\t支持度",
        "# 参数: N=%d min_support=%.4f min_count=%d" % (n, min_support, min_count),
    ]
    sc.parallelize(header + lines, 1).saveAsTextFile(output_path)

    total = sum(len(v) for v in freq.values())
    print("频繁项集总数 = %d" % total)
    print("结果已写出: %s" % output_path)
    print("总耗时: %.2f s" % (time.time() - t_all))
    sc.stop()


if __name__ == "__main__":
    main()
