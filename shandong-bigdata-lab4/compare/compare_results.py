# -*- coding: utf-8 -*-
"""
实验四 结果一致性校验：逐行比较非并行版与并行版的输出

用法：
    python3 compare_results.py result_seq.txt result_spark.txt
判定：
    两者解析出的 (项集大小, 项集) -> 支持度计数 映射完全相同 -> 输出 MATCH
"""
import sys


def load(path):
    result = {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line or line.startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) < 4:
                continue
            k, itemset, count, support = parts[0], parts[1], parts[2], parts[3]
            result[(int(k), itemset)] = (int(count), support)
    return result


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    a_path, b_path = sys.argv[1], sys.argv[2]
    a, b = load(a_path), load(b_path)

    print("非并行版 %s : %d 条频繁项集" % (a_path, len(a)))
    print("并行版   %s : %d 条频繁项集" % (b_path, len(b)))

    only_a = sorted(set(a) - set(b))
    only_b = sorted(set(b) - set(a))
    diff_count = sorted(k for k in set(a) & set(b) if a[k][0] != b[k][0])
    diff_support = sorted(k for k in set(a) & set(b) if a[k][1] != b[k][1])

    for k in sorted(set(x[0] for x in set(a) | set(b))):
        na = sum(1 for x in a if x[0] == k)
        nb = sum(1 for x in b if x[0] == k)
        flag = "OK" if (na == nb and not any(x[0] == k for x in only_a + only_b)) else "DIFF"
        print("  k=%d : 非并行 %4d 个 / 并行 %4d 个  %s" % (k, na, nb, flag))

    ok = not only_a and not only_b and not diff_count and not diff_support
    if only_a:
        print("仅在非并行版出现 %d 个，例如: %s" % (len(only_a), only_a[:5]))
    if only_b:
        print("仅在并行版出现 %d 个，例如: %s" % (len(only_b), only_b[:5]))
    if diff_count:
        print("支持度计数不一致 %d 个，例如: %s" % (len(diff_count), diff_count[:5]))
    if diff_support:
        print("支持度比例不一致 %d 个，例如: %s" % (len(diff_support), diff_support[:5]))

    print("\n结论: %s" % ("MATCH —— 两种实现结果完全一致" if ok else "MISMATCH —— 两种实现结果不一致"))
    sys.exit(0 if ok else 2)


if __name__ == "__main__":
    main()
