#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MapReduce Reducer 端。

Hadoop Streaming 保证：进入 Reducer 的行已按 key 排序，同一个 key 连续出现。
因此 Reducer 只需要记住"上一个 key"，key 一变就把上一个 key 的结果输出，
内存中只保留当前这一个 key 的状态 —— 这正是 Reducer 能吃下海量数据的原因。

用法:
    python3 reducer.py <job>  < 已排序的 mapper 输出
"""
import sys


def main():
    job = sys.argv[1] if len(sys.argv) > 1 else "traffic"
    out = sys.stdout
    cur = None
    pv = 0
    ips = set()
    pages = set()

    def flush():
        if cur is None:
            return
        if job == "traffic":
            # key = "D\t2026-12-01"：行数 = 当天 PV，去重 IP 数 = 当天 UV
            out.write("%s\t%d\t%d\n" % (cur, pv, len(ips)))
        elif job == "session":
            # 多个 Mapper 会为同一个 (日期|IP) 各输出一行，这里要做并集
            if len(pages) > 1:
                out.write("%s\t%s\n" % (cur, ",".join(sorted(pages))))
        else:
            out.write("%s\t%d\n" % (cur, pv))

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        parts = line.split("\t")
        key = "\t".join(parts[:-1])
        val = parts[-1]
        if key != cur:
            flush()
            cur = key
            pv = 0
            ips = set()
            pages = set()
        if job == "traffic":
            pv += 1
            ips.add(val)
        elif job == "session":
            # Mapper 端已把同一会话的页面用逗号拼成一行，这里拆开做并集
            pages.update(val.split(","))
        else:
            pv += int(val)
    flush()


if __name__ == "__main__":
    main()