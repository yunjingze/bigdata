# -*- coding: utf-8 -*-
"""
实验四 非并行化实现：Apriori 频繁项集挖掘（单机、纯 Python，无第三方依赖）

算法流程（逐层搜索）：
  1) k=1：统计每个商品的支持度，保留 >= min_count 的商品，得到频繁 1-项集 F1；
  2) k>=2：
     a. 候选生成：由 F(k-1) 做前缀连接得到候选 k-项集，并用 Apriori 性质剪枝
        （候选的任一 (k-1) 子集必须频繁）；
     b. 支持度计数：扫描全部交易，枚举每条交易内的 k 元组合，命中候选集则计数 +1；
     c. 保留计数 >= min_count 的项集作为 F(k)；F(k) 为空时结束。
  3) 两个"加速但不改变结果"的常用优化：
     - 交易缩减：只有出现在 F(k-1) 中的商品才可能出现在 F(k) 中，其余商品可先剔除；
     - 候选集整体建 set，逐条交易做一次哈希查找即可判断命中。

用法：
    python3 apriori_seq.py --input transactions.txt --min-support 0.01 --out result_seq.txt
"""
import argparse
import math
import time
from collections import Counter
from itertools import combinations


def read_transactions(path):
    """读取数据集：一行一条交易 -> [tuple(去重且排序后的商品), ...]"""
    transactions = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            transactions.append(tuple(sorted(set(x.strip() for x in line.split(",") if x.strip()))))
    return transactions


def gen_candidates(prev_itemsets, k):
    """
    由频繁 (k-1)-项集生成候选 k-项集（前缀连接 + 剪枝）
    prev_itemsets: 频繁 (k-1)-项集集合，元素为已排序的 tuple
    """
    prev_itemsets = sorted(prev_itemsets)
    cands = set()
    for i in range(len(prev_itemsets)):
        a = prev_itemsets[i]
        for j in range(i + 1, len(prev_itemsets)):
            b = prev_itemsets[j]
            # 只在"前 k-2 项相同"时连接，避免重复枚举
            if a[:-1] != b[:-1]:
                if a[:-1] < b[:-1]:
                    continue
                break
            cand = a + (b[-1],)
            # Apriori 剪枝：任一 (k-1) 子集不频繁，则 cand 不可能频繁
            if all(tuple(x for t, x in enumerate(cand) if t != m) in prev_itemsets
                   for m in range(k)):
                cands.add(cand)
    return cands


def apriori(transactions, min_count, max_k=6):
    """返回 {k: {项集(tuple): 支持度计数}}，min_count 为绝对支持度阈值"""
    n = len(transactions)
    freq = {}
    t_start = time.time()

    # ---------- k = 1 ----------
    counts = Counter(item for t in transactions for item in t)
    f1 = {tuple([item]): c for item, c in counts.items() if c >= min_count}
    freq[1] = f1
    print("k=1  候选 %6d 个 -> 频繁 %6d 个  (%.2f s)" % (len(counts), len(f1), time.time() - t_start))

    # ---------- k >= 2 ----------
    k = 2
    while k <= max_k and freq.get(k - 1):
        t_level = time.time()
        prev = set(freq[k - 1])
        # 交易缩减：只保留出现在 F(k-1) 中的商品
        relevant = set(item for itemset in prev for item in itemset)
        cands = gen_candidates(prev, k)
        if not cands:
            break

        counts = Counter()
        for t in transactions:
            if len(t) < k:
                continue
            items = [x for x in t if x in relevant]
            if len(items) < k:
                continue
            for cand in combinations(items, k):
                if cand in cands:
                    counts[cand] += 1

        fk = {c: v for c, v in counts.items() if v >= min_count}
        print("k=%d  候选 %6d 个 -> 频繁 %6d 个  (%.2f s)" %
              (k, len(cands), len(fk), time.time() - t_level))
        if not fk:
            break
        freq[k] = fk
        k += 1

    return freq


def main():
    ap = argparse.ArgumentParser(description="Apriori 频繁项集挖掘（非并行实现）")
    ap.add_argument("--input", default="transactions.txt")
    ap.add_argument("--min-support", type=float, default=0.01, help="最小支持度比例，0.01 表示 1%%")
    ap.add_argument("--max-k", type=int, default=6)
    ap.add_argument("--out", default="result_seq.txt")
    args = ap.parse_args()

    t0 = time.time()
    transactions = read_transactions(args.input)
    n = len(transactions)
    # 与 Spark 版使用完全相同的阈值取整规则，保证两侧判定一致
    min_count = int(math.ceil(args.min_support * n))
    print("交易条数 N = %d，min_support = %.4f -> min_count = %d" % (n, args.min_support, min_count))

    t1 = time.time()
    freq = apriori(transactions, min_count, args.max_k)
    t2 = time.time()

    # 规范化输出：按 (项集大小, 项集字典序) 排序，便于与并行结果逐行 diff
    lines = []
    for k in sorted(freq):
        for itemset in sorted(freq[k]):
            lines.append("%d\t%s\t%d\t%.6f" % (k, ",".join(itemset), freq[k][itemset],
                                              freq[k][itemset] / float(n)))
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("# 实验四 Apriori 频繁项集 —— 非并行版\n")
        f.write("# 格式: 项集大小\t项集(逗号分隔)\t支持度计数\t支持度\n")
        f.write("# 参数: N=%d min_support=%.4f min_count=%d\n" % (n, args.min_support, min_count))
        f.write("\n".join(lines) + "\n")

    total = sum(len(v) for v in freq.values())
    print("频繁项集总数 = %d，已写出 %s" % (total, args.out))
    print("耗时: 读数据 %.2f s，挖掘 %.2f s，合计 %.2f s" % (t1 - t0, t2 - t1, t2 - t0))


if __name__ == "__main__":
    main()
